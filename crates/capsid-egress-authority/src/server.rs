use std::{convert::Infallible, fs, os::unix::fs::MetadataExt as _, time::Duration};

use capsid_cluster_protocol::MAX_EGRESS_BODY_BYTES;
use capsid_core::units::{KIB, bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::{
    ServiceTask, StateRoot,
    net::{self, read_body},
};
use capsid_membership::MemberLink;
use capsid_model::api::route;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    http::{HeaderValue, Method, Request, Response, StatusCode, header::CONTENT_TYPE},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{net::UnixStream, time};
use zeroize::Zeroizing;

use crate::source::Source;

const MAX_CONNECTIONS: usize = 64;

const MAX_HEADERS: usize = 16;

const MAX_BUFFER_BYTES: usize = bytes_usize(16 * KIB);

const HEADER_TIMEOUT: Duration = Duration::from_secs(1);

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(3);

struct Payload(Zeroizing<Vec<u8>>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

async fn answer(source: Source, request: Request<Incoming>) -> Result<Response<Full<Bytes>>> {
    if request.method() != Method::POST || request.uri().path() != route::EGRESS_LOCAL {
        return Err(Error::not_found("unknown egress authority operation"));
    }

    let bytes = read_body(
        request.into_body(),
        bytes_usize(MAX_EGRESS_BODY_BYTES),
        "an egress authority request",
    )
    .await?;
    let question = serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid egress question").with_source(error))?;
    let reply = Payload(source.forward(question).await?);
    let mut response = Response::new(Full::new(Bytes::from_owner(reply)));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Ok(response)
}

pub struct Authority {
    task: ServiceTask<Error>,

    source: Source,
}

impl Authority {
    pub fn start(root: StateRoot, link: MemberLink) -> Result<Self> {
        let path = root.egress_socket();
        let listener = net::bind_owned_socket(&path)?;
        let inode = fs::metadata(&path)?.ino();
        let source = Source::new(root, link);
        let serving = source.clone();
        let task = ServiceTask::spawn("worker egress authority", move |stop| async move {
            net::serve_connections(
                listener,
                MAX_CONNECTIONS,
                stop,
                "worker egress authority connection",
                |stream| connection(serving.clone(), stream),
            )
            .await;
            if fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.ino() == inode) {
                fs::remove_file(path)?;
            }
            Ok(())
        });
        Ok(Self { task, source })
    }

    pub fn source(&self) -> &Source {
        &self.source
    }

    pub fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub async fn shutdown(self) -> Result<()> {
        self.source.update(None);
        self.task.shutdown().await
    }
}

async fn connection(source: Source, stream: UnixStream) -> Result<()> {
    let service = service_fn(move |request| {
        let source = source.clone();
        async move {
            let response = answer(source, request)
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
        b"egress authority denied or unavailable",
    )));
    *response.status_mut() =
        StatusCode::from_u16(error.category().status()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    response
}
