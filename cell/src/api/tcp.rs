//! Authorized, bounded TCP attachment to a declared port in a specific VM boot.

use super::{Action, ApiError, ApiState, GuestEndpoint, attachments};
use crate::{
    cluster::attachments::{Operation, Target},
    host,
};
use axum::{
    body::Body,
    extract::{Path, State},
    http::StatusCode,
    response::Response,
};
use serde::{Deserialize, Serialize};
use std::{
    io,
    num::NonZeroU16,
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Selection {
    Local { endpoint: GuestEndpoint },
    Remote { target: Target },
}

pub(super) async fn attach(
    State(state): State<ApiState>,
    Path((target, port)): Path<(String, NonZeroU16)>,
    mut request: axum::extract::Request,
) -> Result<Response, ApiError> {
    let headers = request.headers();
    if headers
        .get("upgrade")
        .is_none_or(|value| value != "cell-tcp-v1")
        || !headers
            .get("connection")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
            })
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "TCP attachment requires a cell-tcp-v1 HTTP upgrade".into(),
        ));
    }
    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "streaming attachment limit reached".into(),
            )
        })?;
    let selection: Selection =
        serde_json::from_value(state.call(Action::TcpAttach(target, port)).await?.0)
            .map_err(io::Error::other)?;
    let endpoint = match selection {
        Selection::Local { endpoint } => endpoint,
        Selection::Remote { target } => {
            if !attachments::accepts_proxy(request.headers()) {
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    "remote TCP requires a client supporting delegated attachments".into(),
                ));
            }
            let plan = state
                .cluster
                .attachment_plan((*state.root).clone(), target.node)
                .await?
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "remote TCP requires an enrolled attachment relay",
                    )
                })?;
            let delegation = state
                .cluster
                .delegate_attachment(
                    (*state.root).clone(),
                    plan,
                    target,
                    Operation::Tcp { port },
                    Box::new(permit),
                )
                .await?;
            return Ok(attachments::delegated(delegation));
        }
    };
    let socket = tokio::task::spawn_blocking(move || -> io::Result<_> {
        use cell_protocol::{forwarding, read_frame, write_frame};
        let mut wire = host::connect_vsock(
            &endpoint.socket,
            forwarding::PORT,
            forwarding::CONNECT_TIMEOUT,
        )?;
        write_frame(
            &mut wire,
            &forwarding::Request {
                version: forwarding::VERSION,
                attempt: endpoint.attempt.clone(),
                port,
            },
        )?;
        let response: forwarding::Response = read_frame(&mut wire)?;
        if response.version != forwarding::VERSION
            || response.attempt != endpoint.attempt
            || !response.accepted
        {
            return Err(io::Error::other(
                "guest TCP attachment rejected for the selected attempt and port",
            ));
        }
        let (raw, relay) = UnixStream::pair()?;
        raw.set_nonblocking(true)?;
        let relay = OwnedFd::from(relay).into();
        Ok((raw, relay, wire.into_socket()))
    })
    .await
    .map_err(io::Error::other)??;
    let (socket, relay, framed) = socket;
    let mut guest = tokio::net::UnixStream::from_std(socket)?;
    let upgrade = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(5), upgrade).await {
            let cancel = Cancel(Arc::new(AtomicBool::new(false)));
            let stopped = Arc::clone(&cancel.0);
            // The guest's transport is framed, including FIN and completion
            // receipts. Keep HTTP attachment bytes on the raw side of the codec.
            let codec = tokio::task::spawn_blocking(move || {
                cell_protocol::forwarding::relay(relay, framed, stopped)
            });
            let mut stream = hyper_util::rt::TokioIo::new(upgraded);
            if tokio::io::copy_bidirectional(&mut stream, &mut guest)
                .await
                .is_err()
            {
                cancel.0.store(true, Ordering::Release);
            }
            let _ = codec.await;
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("Connection", "upgrade")
        .header("Upgrade", "cell-tcp-v1")
        .body(Body::empty())
        .map_err(|error| io::Error::other(error).into())
}
