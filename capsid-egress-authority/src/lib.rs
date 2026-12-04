#[cfg(test)]
mod testing;

use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    fs,
    num::NonZeroU64,
    os::unix::fs::MetadataExt as _,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_cluster_protocol::Route;
use capsid_egress::{
    gateway, grants as wire,
    grants::{Handle, Scope},
};
use capsid_error::{Error, Result, retained_category};
#[cfg(feature = "fault-injection")]
use capsid_fault as fault;
use capsid_host::{ServiceTask, StateLayout, net};
use capsid_membership::load_membership;
use capsid_model::{
    AttemptId, Instance, InstanceId, PendingReason, ProcessIdentity,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER, route},
    cluster::{Role, WorkerSession},
    time::BootId,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{
        HeaderValue, Method, Request as HttpRequest, Response, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use tokio::{
    net::UnixStream,
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityRequest {
    pub version: u32,
    pub session: WorkerSession,
    pub action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Termination {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub host_boot_id: BootId,
    pub supervisor: Option<ProcessIdentity>,
    pub cleanup: CleanupState,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Launch {
        instance: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    },
    Account {
        request: wire::Request,
    },
    Credential {
        request: wire::CredentialRequest,
    },
    Terminated {
        owner: Scope,
        proof: Termination,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Grant,
    Credential,
}

// Bounds each of the pending, retry, and cleaned sets in `State`.
const MAX_TRACKED: usize = 64;

const MAX_JOBS: usize = 16;

const MAX_CONNECTIONS: usize = 8;

const MAX_HEADERS: usize = 16;

const MAX_BUFFER_BYTES: usize = 16 * 1024;

const JOB_TIMEOUT: Duration = Duration::from_secs(2);

const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

const RETRY_DELAY: Duration = Duration::from_millis(250);

const PENDING_TTL: Duration = Duration::from_secs(3);

const HEADER_TIMEOUT: Duration = Duration::from_secs(1);

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Key {
    instance: InstanceId,
    attempt: AttemptId,
    command: Option<NonZeroU64>,
}

enum Work {
    Launch {
        instance: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    },
    Cleanup {
        owner: Scope,
        proof: Termination,
    },
}

impl Work {
    fn key(&self) -> Key {
        match self {
            Self::Launch {
                instance,
                attempt,
                command,
            } => Key {
                instance: *instance,
                attempt: *attempt,
                command: Some(*command),
            },
            Self::Cleanup { owner, .. } => Key {
                instance: owner.instance,
                attempt: owner.attempt,
                command: None,
            },
        }
    }
}

struct Pending {
    deadline: Instant,
    reply: oneshot::Receiver<Result<Vec<u8>>>,
    stop: CancellationToken,
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct State {
    session: Option<WorkerSession>,
    pending: HashMap<Key, Pending>,
    cleaned: VecDeque<Key>,
    retry: HashMap<Key, Instant>,
}

struct Job {
    work: Work,
    session: WorkerSession,
    reply: oneshot::Sender<Result<Vec<u8>>>,
    stop: CancellationToken,
}

#[derive(Clone)]
pub struct Source {
    root: PathBuf,
    shared: Arc<Mutex<State>>,
    sender: mpsc::Sender<Job>,
}

fn unavailable() -> Error {
    PendingReason::AuthorityUnavailable.into()
}

impl Source {
    pub fn socket(&self) -> PathBuf {
        self.root.egress_socket()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        let mut state = capsid_host::lock(&self.shared);
        if state.session != session {
            state.pending.clear();
            state.cleaned.clear();
            state.retry.clear();
        }

        state.session = session;
    }

    pub fn launch(&self, instance: &Instance, command: NonZeroU64) -> Result<Handle> {
        let bytes = self.poll(Work::Launch {
            instance: instance.id,
            attempt: instance.attempt,
            command,
        })?;
        let handle: Handle = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        if handle.scope.instance != instance.id
            || handle.scope.attempt != instance.attempt
            || Some(handle.scope.node) != instance.worker
        {
            return Err(unavailable());
        }
        Ok(handle)
    }

    pub fn finish(&self, owner: Scope, proof: WorkerRecord) -> Result<()> {
        if proof.instance != owner.instance
            || proof.attempt != owner.attempt
            || proof.cleanup != CleanupState::TerminationConfirmed
        {
            return Err(unavailable());
        }

        {
            let mut state = capsid_host::lock(&self.shared);
            let launch = |key: &Key| {
                key.instance == owner.instance
                    && key.attempt == owner.attempt
                    && key.command.is_some()
            };
            // Termination proof supersedes every outstanding launch delivery for
            // this attempt, including a response already waiting in its channel.
            state.pending.retain(|key, _| !launch(key));
            state.retry.retain(|key, _| !launch(key));
        }
        self.poll(Work::Cleanup {
            owner,
            proof: Termination {
                instance: proof.instance,
                attempt: proof.attempt,
                host_boot_id: proof.host_boot_id,
                supervisor: proof.supervisor,
                cleanup: proof.cleanup,
            },
        })
        .map(|_| ())
    }

    fn poll(&self, work: Work) -> Result<Vec<u8>> {
        let mut state = capsid_host::lock(&self.shared);
        let session = state.session.ok_or_else(unavailable)?;
        let key = work.key();
        if key.command.is_none() && state.cleaned.contains(&key) {
            return Ok(b"null".to_vec());
        }

        let now = Instant::now();
        state.pending.retain(|_, pending| pending.deadline > now);
        state.retry.retain(|_, deadline| *deadline > now);
        if let Some(mut pending) = state.pending.remove(&key) {
            match pending.reply.try_recv() {
                Ok(Ok(bytes)) => {
                    if key.command.is_none() {
                        if state.cleaned.len() == MAX_TRACKED {
                            state.cleaned.pop_front();
                        }

                        state.cleaned.push_back(key);
                    }
                    return Ok(bytes);
                }
                Err(oneshot::error::TryRecvError::Empty) => {
                    state.pending.insert(key, pending);
                    return Err(unavailable());
                }
                Ok(Err(error)) => {
                    // Only an explicit controller rejection can end preparation.
                    // Cleanup keeps retrying until the original owner acknowledges it.
                    if key.command.is_some()
                        && let Some(code) = retained_category(&error)
                        && code.is_terminal_startup_rejection()
                    {
                        return Err(Error::new(
                            code,
                            format!("restricted network authority rejected launch ({code:?})"),
                        ));
                    }
                }
                Err(oneshot::error::TryRecvError::Closed) => {}
            }

            if state.retry.len() >= MAX_TRACKED {
                state.retry.clear();
            }

            state.retry.insert(key, now + RETRY_DELAY);
            return Err(unavailable());
        }

        if state.pending.len() >= MAX_TRACKED || state.retry.contains_key(&key) {
            return Err(unavailable());
        }

        let (reply, receiver) = oneshot::channel();
        let stop = CancellationToken::new();
        self.sender
            .try_send(Job {
                work,
                session,
                reply,
                stop: stop.clone(),
            })
            .map_err(|_| unavailable())?;
        state.pending.insert(
            key,
            Pending {
                deadline: now + PENDING_TTL,
                reply: receiver,
                stop,
            },
        );
        Err(unavailable())
    }

    async fn forward(&self, session: WorkerSession, mut action: Action) -> Result<Vec<u8>> {
        let membership = load_membership(&self.root, Role::Worker)?;
        if capsid_host::lock(&self.shared).session != Some(session) {
            return Err(unavailable());
        }

        if let Action::Terminated { owner, .. } = &mut action {
            owner.cluster.get_or_insert(membership.cluster.id);
        }

        let scope = match &action {
            Action::Account { request } => Some(&request.handle.scope),
            Action::Credential { request } => Some(&request.handle.scope),
            Action::Terminated { owner, .. } => Some(owner),
            Action::Launch { .. } => None,
        };
        if scope.is_some_and(|scope| {
            scope.cluster != Some(membership.cluster.id) || scope.node != session.node
        }) {
            return Err(Error::denied(
                "network grant belongs to another enrolled owner",
            ));
        }

        let route = if matches!(&action, Action::Credential { .. }) {
            Route::EgressCredential
        } else {
            Route::Egress
        };
        let bytes = tokio::time::timeout(
            FORWARD_TIMEOUT,
            capsid_cluster_protocol::request_bytes(
                &self.root,
                &membership.cluster,
                Some(membership.credentials()),
                route,
                &AuthorityRequest {
                    version: versions::CLUSTER_PROTOCOL,
                    session,
                    action,
                },
            ),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|error| Error::from(gateway::authority_error(error.into())))?;
        if capsid_host::lock(&self.shared).session != Some(session) {
            let _erased = Zeroizing::new(bytes);
            return Err(unavailable());
        }
        Ok(bytes)
    }

    async fn execute(&self, session: WorkerSession, work: Work) -> Result<Vec<u8>> {
        match work {
            Work::Launch {
                instance,
                attempt,
                command,
            } => {
                self.forward(
                    session,
                    Action::Launch {
                        instance,
                        attempt,
                        command,
                    },
                )
                .await
            }
            Work::Cleanup { owner, proof } => {
                self.forward(session, Action::Terminated { owner, proof })
                    .await
            }
        }
    }
}

struct Payload(Zeroizing<Vec<u8>>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

async fn request(source: Source, request: HttpRequest<Incoming>) -> Result<Response<Full<Bytes>>> {
    if request.method() != Method::POST {
        return Err(Error::invalid("network authority requires POST"));
    }

    let path = request.uri().path().to_owned();
    let bytes = Limited::new(
        request.into_body(),
        capsid_cluster_protocol::EGRESS_BODY_LIMIT,
    )
    .collect()
    .await
    .map_err(|_| unavailable())?
    .to_bytes();
    let credential = path == route::EGRESS_CREDENTIAL;
    let action = match path.as_str() {
        route::EGRESS_LOCAL => Action::Account {
            request: serde_json::from_slice(&bytes)
                .map_err(|_| Error::invalid("invalid network authority frame"))?,
        },
        route::EGRESS_CREDENTIAL => Action::Credential {
            request: serde_json::from_slice(&bytes)
                .map_err(|_| Error::invalid("invalid credential authority frame"))?,
        },
        _ => {
            return Err(Error::not_found("unknown network authority operation"));
        }
    };
    let session = capsid_host::lock(&source.shared)
        .session
        .ok_or_else(unavailable)?;
    #[cfg(feature = "fault-injection")]
    let checkpoint = match &action {
        Action::Account { request } => {
            use capsid_egress::grants::Action as Accounting;
            match &request.action {
                Accounting::Reserve { id, .. } => Some(("egress_reserve_reply", *id)),
                Accounting::Dispatch { id } => Some(("egress_dispatch_reply", *id)),
                Accounting::Credit { id, .. } => Some(("egress_credit_reply", *id)),
                Accounting::Close { id, .. } => Some(("egress_close_reply", *id)),
                _ => None,
            }
        }
        _ => None,
    };
    let bytes = source.forward(session, action).await?;
    #[cfg(feature = "fault-injection")]
    if let Some((name, id)) = checkpoint {
        fault::reply(&source.root, name, &id.to_string()).await?;
    }

    let mut response = Response::new(Full::new(Bytes::from_owner(Payload(Zeroizing::new(bytes)))));
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static(if credential {
            "application/octet-stream"
        } else {
            "application/json"
        }),
    );
    if credential {
        response.headers_mut().insert(
            CREDENTIAL_VERSION_HEADER,
            HeaderValue::from_static(CREDENTIAL_VERSION),
        );
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    Ok(response)
}

pub struct Authority {
    task: ServiceTask<Error>,
    source: Detached,
}

// Dropping the authority ends the session so no launch waits on a stopped task.
struct Detached(Source);

impl Drop for Detached {
    fn drop(&mut self) {
        self.0.update(None);
    }
}

impl Authority {
    pub fn start(root: PathBuf) -> Result<Self> {
        let path = root.egress_socket();
        let listener = net::bind_owned_socket(&path)?;
        let inode = fs::metadata(&path)?.ino();
        let (sender, jobs) = mpsc::channel::<Job>(MAX_JOBS);
        let source = Source {
            root,
            shared: Arc::new(Mutex::new(State {
                session: None,
                pending: HashMap::new(),
                cleaned: VecDeque::new(),
                retry: HashMap::new(),
            })),
            sender,
        };
        let serving = source.clone();
        let task = ServiceTask::spawn("worker network authority", move |stop| async move {
            let connections = net::serve_connections(
                listener,
                MAX_CONNECTIONS,
                stop.clone(),
                "worker network authority connection",
                {
                    let serving = serving.clone();
                    move |stream| connection(serving.clone(), stream)
                },
            );
            let connections = async move { Ok::<_, Error>(connections.await?) };
            let result = tokio::try_join!(connections, run_jobs(serving, jobs, stop)).map(|_| ());
            if fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.ino() == inode) {
                fs::remove_file(path)?;
            }
            result
        });
        Ok(Self {
            task,
            source: Detached(source),
        })
    }

    pub fn source(&self) -> Source {
        self.source.0.clone()
    }

    pub fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub async fn shutdown(self) -> Result<()> {
        self.source.0.update(None);
        self.task.shutdown().await
    }
}

async fn run_jobs(
    source: Source,
    mut jobs: mpsc::Receiver<Job>,
    stop: CancellationToken,
) -> Result<()> {
    let mut running = JoinSet::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            Some(result) = running.join_next(), if !running.is_empty() => result?,
            Some(job) = jobs.recv(), if running.len() < MAX_JOBS => {
                running.spawn(run_job(source.clone(), job));
            }
        }
    }

    running.shutdown().await;
    Ok(())
}

async fn run_job(source: Source, job: Job) {
    let result = tokio::select! {
        () = job.stop.cancelled() => Err(unavailable()),
        result = tokio::time::timeout(JOB_TIMEOUT, source.execute(job.session, job.work)) => {
            result.unwrap_or_else(|_| Err(unavailable()))
        }
    };
    let _ = job.reply.send(result);
}

async fn connection(source: Source, stream: UnixStream) -> Result<()> {
    let service = service_fn(move |input| {
        let source = source.clone();
        async move {
            let response = request(source, input)
                .await
                .unwrap_or_else(|error| rejection(&error));
            Ok::<_, Infallible>(response)
        }
    });
    let connection = hyper::server::conn::http1::Builder::new()
        .keep_alive(false)
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_BUFFER_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .serve_connection(TokioIo::new(stream), service);
    let _ = tokio::time::timeout(CONNECTION_TIMEOUT, connection).await;
    Ok(())
}

fn rejection(error: &Error) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from_static(
        b"network authority denied or unavailable",
    )));
    *response.status_mut() =
        StatusCode::from_u16(error.category().status()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    response
}

#[cfg(test)]
mod tests;
