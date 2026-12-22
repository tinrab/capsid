use std::{convert::Infallible, fs, os::unix::fs::MetadataExt as _, time::Duration};

use capsid_cluster_protocol::MAX_EGRESS_BODY_BYTES;
use capsid_core::{
    OCTET_STREAM,
    units::{KIB, bytes_usize},
};
use capsid_egress::grants::Action as Accounting;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{ServiceTask, StateRoot, net};
use capsid_membership::MemberLink;
use capsid_model::{
    RequestId,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER, route},
};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{
        HeaderValue, Method, Request as HttpRequest, Response, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{net::UnixStream, sync::mpsc, task::JoinSet, time};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::{
    Action,
    source::{Job, Source, unavailable},
};

const MAX_JOBS: usize = 16;

const MAX_CONNECTIONS: usize = 8;

const MAX_HEADERS: usize = 16;

const MAX_BUFFER_BYTES: usize = bytes_usize(16 * KIB);

const JOB_TIMEOUT: Duration = Duration::from_secs(2);

const HEADER_TIMEOUT: Duration = Duration::from_secs(1);

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(3);

struct Payload(Zeroizing<Vec<u8>>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

// The fault that loses the reply to an accounting request after the controller took it.
fn reply_fault(action: &Action) -> Option<(&'static str, RequestId)> {
    let Action::Account { request } = action else {
        return None;
    };
    match &request.action {
        Accounting::Reserve { id, .. } => Some(("egress_reserve_reply", *id)),
        Accounting::Dispatch { id } => Some(("egress_dispatch_reply", *id)),
        Accounting::Credit { id, .. } => Some(("egress_credit_reply", *id)),
        Accounting::Close { id, .. } => Some(("egress_close_reply", *id)),
        Accounting::Check
        | Accounting::Snapshot
        | Accounting::Cancel { .. }
        | Accounting::Renew { .. } => None,
    }
}

async fn request(source: Source, request: HttpRequest<Incoming>) -> Result<Response<Full<Bytes>>> {
    if request.method() != Method::POST {
        return Err(Error::invalid("network authority requires POST"));
    }

    let path = request.uri().path().to_owned();
    let bytes = Limited::new(request.into_body(), bytes_usize(MAX_EGRESS_BODY_BYTES))
        .collect()
        .await
        .map_err(|error| Error::invalid("unreadable network authority request").with_source(error))?
        .to_bytes();
    let credential = path == route::EGRESS_CREDENTIAL;
    let action = match path.as_str() {
        route::EGRESS_LOCAL => Action::Account {
            request: serde_json::from_slice(&bytes).map_err(|error| {
                Error::invalid("invalid network authority frame").with_source(error)
            })?,
        },
        route::EGRESS_CREDENTIAL => Action::Credential {
            request: serde_json::from_slice(&bytes).map_err(|error| {
                Error::invalid("invalid credential authority frame").with_source(error)
            })?,
        },
        _ => {
            return Err(Error::not_found("unknown network authority operation"));
        }
    };
    let session = source.session().ok_or_else(unavailable)?;
    let checkpoint = reply_fault(&action);
    let bytes = source.forward(session, action).await?;
    if let Some((name, id)) = checkpoint {
        fault::reply(&source.root, name, &id).await?;
    }

    let mut response = Response::new(Full::new(Bytes::from_owner(Payload(Zeroizing::new(bytes)))));
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static(if credential {
            OCTET_STREAM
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
    pub fn start(root: StateRoot, link: MemberLink) -> Result<Self> {
        let path = root.egress_socket();
        let listener = net::bind_owned_socket(&path)?;
        let inode = fs::metadata(&path)?.ino();
        let (sender, jobs) = mpsc::channel::<Job>(MAX_JOBS);
        let source = Source::new(root, link, sender);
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
            let connections = async move {
                connections.await;
                Ok(())
            };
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
        result = time::timeout(JOB_TIMEOUT, source.execute(job.session, job.work)) => {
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
    let connection = http1::Builder::new()
        .keep_alive(false)
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_BUFFER_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .serve_connection(TokioIo::new(stream), service);
    let _ = time::timeout(CONNECTION_TIMEOUT, connection).await;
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
