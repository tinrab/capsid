use std::{io, path::PathBuf, time::Duration};

use hyper_util::rt::TokioIo;
use tokio_util::sync::CancellationToken;

use super::{ApiError, ApiState, CopyRequest};
use crate::{domain::AttemptId, error::Category, host, management, runtime::Channel};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(35);
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) async fn abandon(state: &ApiState, id: AttemptId) {
    if let Err(error) = state.management_close(id, true).await {
        eprintln!("management copy cleanup: {}", error.1);
    }
}

pub(crate) async fn relay(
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
                version: cell_protocol::VERSION,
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
    fn ready(&self) -> io::Result<Channel> {
        self.handle.block_on(wait_ready(&self.state, self.id))
    }

    fn finish(&self, _receipt: Option<&cell_protocol::copy::Receipt>) -> io::Result<()> {
        self.handle.block_on(close_and_wait(&self.state, self.id))
    }
}

async fn wait_ready(state: &ApiState, id: AttemptId) -> io::Result<Channel> {
    host::poll_until_async(STARTUP_TIMEOUT, POLL_INTERVAL, || async move {
        match management_state(state, id).await? {
            management::State::Ready { channel, .. } => Ok(Some(channel)),
            management::State::Terminated { error } => {
                Err(io::Error::other(error.unwrap_or_else(|| {
                    "file-management guest exited before transfer".to_owned()
                })))
            }
            management::State::Pending => Ok(None),
        }
    })
    .await?
    .ok_or_else(|| host::timed_out("file-management startup"))
}

async fn close_and_wait(state: &ApiState, id: AttemptId) -> io::Result<()> {
    state
        .management_close(id, false)
        .await
        .map_err(api_io_error)?;
    host::poll_until_async(STOP_TIMEOUT, POLL_INTERVAL, || async move {
        match management_state(state, id).await? {
            management::State::Terminated { error: None } => Ok(Some(())),
            management::State::Terminated {
                error: Some(message),
            } => Err(io::Error::other(message)),
            _ => Ok(None),
        }
    })
    .await?
    .ok_or_else(|| host::timed_out("file-management termination"))
}

async fn management_state(state: &ApiState, id: AttemptId) -> io::Result<management::State> {
    state.management_state(id).await.map_err(api_io_error)
}

fn api_io_error(error: ApiError) -> io::Error {
    io::Error::new(Category::from_status(error.0.as_u16()).io_kind(), error.1)
}
