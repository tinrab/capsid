//! Authorized, bounded TCP attachment to a declared port in a specific VM boot.

use super::*;
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, Ordering};

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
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
    let permit = state.sessions.clone().try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "streaming attachment limit reached".into(),
        )
    })?;
    let endpoint: GuestEndpoint =
        serde_json::from_value(state.call(Action::TcpAttach(target, port)).await?.0)
            .map_err(io::Error::other)?;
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
        let (raw, relay) = std::os::unix::net::UnixStream::pair()?;
        raw.set_nonblocking(true)?;
        let relay = std::os::fd::OwnedFd::from(relay).into();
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
            let stopped = cancel.0.clone();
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
