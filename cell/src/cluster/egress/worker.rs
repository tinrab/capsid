//! An owned local authority socket and bounded asynchronous grant preparation.

#[cfg(feature = "fault-injection")]
use crate::fault;
use crate::{
    cluster::{sessions::Session, transport},
    domain::{AttemptId, CleanupState, Instance, InstanceId, PendingReason, WorkerRecord},
    egress::{
        gateway,
        grants::{Handle, Scope},
    },
    error::{BoundaryError, Category},
    versions,
};
use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    fs, io,
    num::NonZeroU64,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    http::{Request as HttpRequest, Response, StatusCode},
};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::UnixListener,
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use super::{Action, Request, Termination};

#[cfg(test)]
mod tests;

pub(crate) const MEMORY_MIB: u64 = 64;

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
    reply: oneshot::Receiver<io::Result<Vec<u8>>>,
    stop: CancellationToken,
}
impl Drop for Pending {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct State {
    session: Option<Session>,
    pending: HashMap<Key, Pending>,
    cleaned: VecDeque<Key>,
    retry: HashMap<Key, Instant>,
}
struct Job {
    work: Work,
    session: Session,
    reply: oneshot::Sender<io::Result<Vec<u8>>>,
    stop: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct Source {
    root: PathBuf,
    shared: Arc<Mutex<State>>,
    sender: mpsc::Sender<Job>,
}

fn unavailable() -> io::Error {
    PendingReason::AuthorityUnavailable.into_io()
}

impl Source {
    pub fn socket(&self) -> PathBuf {
        self.root.join("egress.sock")
    }

    pub fn update(&self, session: Option<Session>) {
        if let Ok(mut state) = self.shared.lock() {
            if state.session != session {
                state.pending.clear();
                state.cleaned.clear();
                state.retry.clear();
            }
            state.session = session;
        }
    }

    pub fn launch(&self, instance: &Instance, command: NonZeroU64) -> io::Result<Handle> {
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

    pub fn finish(&self, owner: Scope, proof: WorkerRecord) -> io::Result<()> {
        if proof.instance != owner.instance
            || proof.attempt != owner.attempt
            || proof.cleanup != CleanupState::TerminationConfirmed
        {
            return Err(unavailable());
        }
        {
            let mut state = self.shared.lock().map_err(|_| unavailable())?;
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

    fn poll(&self, work: Work) -> io::Result<Vec<u8>> {
        let mut state = self.shared.lock().map_err(|_| unavailable())?;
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
                        if state.cleaned.len() == 64 {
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
                        && let Some(code) = Category::retained(&error)
                        && code.is_terminal_startup_rejection()
                    {
                        return Err(BoundaryError::new(
                            code,
                            format!("restricted network authority rejected launch ({code:?})"),
                        )
                        .into_io());
                    }
                }
                Err(oneshot::error::TryRecvError::Closed) => {}
            }
            if state.retry.len() >= 64 {
                state.retry.clear();
            }
            state.retry.insert(key, now + Duration::from_millis(250));
            return Err(unavailable());
        }
        if state.pending.len() >= 64 || state.retry.contains_key(&key) {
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
                deadline: now + Duration::from_secs(3),
                reply: receiver,
                stop,
            },
        );
        Err(unavailable())
    }

    async fn forward(&self, session: Session, mut action: Action) -> io::Result<Vec<u8>> {
        let membership = crate::cluster::worker::load_membership(&self.root)?;
        if self.shared.lock().map_err(|_| unavailable())?.session != Some(session) {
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
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "network grant belongs to another enrolled owner",
            ));
        }
        let path = if matches!(&action, Action::Credential { .. }) {
            super::CREDENTIAL_PATH
        } else {
            super::PATH
        };
        let bytes = tokio::time::timeout(
            Duration::from_secs(2),
            transport::request_bytes(
                &membership.cluster,
                Some((&membership.certificate.certificate, &membership.key)),
                axum::http::Method::POST,
                path,
                &Request {
                    version: versions::CLUSTER,
                    session,
                    action,
                },
            ),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(gateway::authority_error)?;
        if self.shared.lock().map_err(|_| unavailable())?.session != Some(session) {
            let _erased = Zeroizing::new(bytes);
            return Err(unavailable());
        }
        Ok(bytes)
    }

    async fn execute(&self, session: Session, work: Work) -> io::Result<Vec<u8>> {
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

async fn request(
    source: Source,
    request: HttpRequest<Incoming>,
) -> io::Result<Response<Full<Bytes>>> {
    if request.method() != axum::http::Method::POST {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "network authority requires POST",
        ));
    }
    let path = request.uri().path().to_owned();
    let bytes = Limited::new(request.into_body(), super::BODY_LIMIT)
        .collect()
        .await
        .map_err(|_| unavailable())?
        .to_bytes();
    let credential = path == "/v1/egress/credential";
    let action = match path.as_str() {
        "/v1/egress/local" => Action::Account {
            request: serde_json::from_slice(&bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid network authority frame",
                )
            })?,
        },
        "/v1/egress/credential" => Action::Credential {
            request: serde_json::from_slice(&bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid credential authority frame",
                )
            })?,
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "unknown network authority operation",
            ));
        }
    };
    let session = source
        .shared
        .lock()
        .map_err(|_| unavailable())?
        .session
        .ok_or_else(unavailable)?;
    #[cfg(feature = "fault-injection")]
    let checkpoint = match &action {
        Action::Account { request } => {
            use crate::egress::grants::Action as Accounting;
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
        "content-type",
        axum::http::HeaderValue::from_static(if credential {
            "application/octet-stream"
        } else {
            "application/json"
        }),
    );
    if credential {
        response.headers_mut().insert(
            "x-cell-credential-version",
            axum::http::HeaderValue::from_static("1"),
        );
        response.headers_mut().insert(
            "cache-control",
            axum::http::HeaderValue::from_static("no-store"),
        );
    }
    Ok(response)
}

pub(crate) struct Task {
    source: Source,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<io::Result<()>>,
}

impl Task {
    pub async fn start(root: PathBuf) -> io::Result<Self> {
        let path = root.join("egress.sock");
        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                if !metadata.file_type().is_socket()
                    || metadata.uid() != rustix::process::geteuid().as_raw()
                {
                    return Err(io::Error::other(
                        "network authority socket has another owner",
                    ));
                }
                fs::remove_file(&path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let inode = fs::metadata(&path)?.ino();
        let (sender, mut jobs) = mpsc::channel::<Job>(16);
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
        let stop = CancellationToken::new();
        let ending = stop.clone();
        let selected = source.clone();
        let task = tokio::spawn(async move {
            let slots = Arc::new(Semaphore::new(8));
            let mut tasks = JoinSet::new();
            let result = async {
                loop {
                    tokio::select! {
                        _ = ending.cancelled() => break,
                        Some(result) = tasks.join_next(), if !tasks.is_empty() => { result.map_err(io::Error::other)?; },
                        Some(job) = jobs.recv(), if tasks.len() < 16 => {
                            let selected = selected.clone();
                            tasks.spawn(async move {
                                let result = tokio::select! {
                                    _ = job.stop.cancelled() => Err(unavailable()),
                                    result = tokio::time::timeout(Duration::from_secs(2), selected.execute(job.session, job.work)) => result.unwrap_or_else(|_| Err(unavailable())),
                                };
                                let _ = job.reply.send(result);
                            });
                        }
                        accepted = listener.accept() => {
                            while let Some(result) = tasks.try_join_next() { result.map_err(io::Error::other)?; }
                            let (stream, _) = accepted?;
                            let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else { continue };
                            let selected = selected.clone();
                            tasks.spawn(async move {
                                let _permit = permit;
                                let service = service_fn(move |input| {
                                    let selected = selected.clone();
                                    async move {
                                        let response = request(selected, input).await.unwrap_or_else(|error| {
                                            let mut response = Response::new(Full::new(Bytes::from_static(b"network authority denied or unavailable")));
                                            *response.status_mut() = StatusCode::from_u16(Category::from_io(&error).status()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
                                            response
                                        });
                                        Ok::<_, Infallible>(response)
                                    }
                                });
                                let connection = hyper::server::conn::http1::Builder::new().keep_alive(false).max_headers(16).max_buf_size(16 * 1024)
                                    .timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(1)).serve_connection(TokioIo::new(stream), service);
                                let _ = tokio::time::timeout(Duration::from_secs(3), connection).await;
                            });
                        }
                    }
                }
                Ok::<_, io::Error>(())
            }.await;
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            drop(listener);
            if fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.ino() == inode) {
                fs::remove_file(path)?;
            }
            result
        });
        Ok(Self { source, stop, task })
    }
    pub fn source(&self) -> Source {
        self.source.clone()
    }
    pub fn check(&self) -> io::Result<()> {
        if self.task.is_finished() {
            Err(io::Error::other("worker network authority stopped"))
        } else {
            Ok(())
        }
    }
    pub async fn shutdown(mut self) -> io::Result<()> {
        self.source.update(None);
        self.stop.cancel();
        (&mut self.task).await.map_err(io::Error::other)?
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.source.update(None);
        self.stop.cancel();
        self.task.abort();
    }
}
