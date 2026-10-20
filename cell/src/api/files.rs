//! Standalone control adapter for the shared staged management transfer.
use super::{ApiState, CopyRequest};
use crate::{domain::AttemptId, management};
use hyper_util::rt::TokioIo;
use std::{io, path::PathBuf, time::Duration};
use tokio_util::sync::CancellationToken;

pub(super) async fn abandon(state: &ApiState, id: AttemptId) {
    if let Err(error) = state.management_close(id, true).await {
        eprintln!("management copy cleanup: {}", error.1);
    }
}

pub(super) async fn relay(
    state: ApiState,
    id: AttemptId,
    staging: PathBuf,
    request: CopyRequest,
    stream: hyper::upgrade::Upgraded,
) -> io::Result<()> {
    let context = state.clone();
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let result = tokio::task::spawn_blocking(move || {
        let control = Local {
            state: context,
            id,
            handle: tokio::runtime::Handle::current(),
        };
        management::transfer::run(
            TokioIo::new(stream),
            staging,
            cell_protocol::copy::Request {
                version: cell_protocol::copy::VERSION,
                attempt_id: id.to_string(),
                request_id: request.request_id.to_string(),
                action: request.action,
            },
            &control,
            cancel,
        )
    })
    .await
    .map_err(io::Error::other)
    .and_then(|result| result);
    abandon(&state, id).await;
    result
}

struct Local {
    state: ApiState,
    id: AttemptId,
    handle: tokio::runtime::Handle,
}
impl management::transfer::Control for Local {
    fn ready(&self) -> io::Result<PathBuf> {
        self.handle.block_on(wait_ready(&self.state, self.id))
    }
    fn finish(&self, _receipt: Option<&cell_protocol::copy::Receipt>) -> io::Result<()> {
        self.handle.block_on(close_and_wait(&self.state, self.id))
    }
}

async fn wait_ready(state: &ApiState, id: AttemptId) -> io::Result<PathBuf> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    loop {
        match state.management_state(id).await.map_err(|error| {
            io::Error::new(
                crate::error::Category::from_status(error.0.as_u16()).io_kind(),
                error.1,
            )
        })? {
            management::State::Ready { socket, .. } => return Ok(socket),
            management::State::Terminated { error } => {
                return Err(io::Error::other(error.unwrap_or_else(|| {
                    "file-management guest exited before transfer".to_owned()
                })));
            }
            management::State::Pending => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "file-management startup timed out",
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn close_and_wait(state: &ApiState, id: AttemptId) -> io::Result<()> {
    state.management_close(id, false).await.map_err(|error| {
        io::Error::new(
            crate::error::Category::from_status(error.0.as_u16()).io_kind(),
            error.1,
        )
    })?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match state.management_state(id).await.map_err(|error| {
            io::Error::new(
                crate::error::Category::from_status(error.0.as_u16()).io_kind(),
                error.1,
            )
        })? {
            management::State::Terminated { error: None } => return Ok(()),
            management::State::Terminated {
                error: Some(message),
            } => return Err(io::Error::other(message)),
            _ => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "file-management termination is not confirmed",
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
