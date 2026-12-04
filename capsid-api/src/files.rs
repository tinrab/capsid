use std::{path::PathBuf, time::Duration};

use capsid_error::{Error, Result};
use capsid_host::diagnostic;
use capsid_model::{AttemptId, api::CopyRequest};
use capsid_protocol::ErrorReport;
use capsid_runtime::Channel;
use capsid_worker::management;
use hyper_util::rt::TokioIo;
use tokio_util::sync::CancellationToken;

use super::{
    ApiState,
    control::instances::{DisposeManagement, InspectManagement},
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(35);
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) async fn abandon(state: &ApiState, id: AttemptId) {
    let dispose = DisposeManagement {
        attempt: id,
        disposal: management::Disposal::Release,
    };
    if let Err(error) = state.call(dispose).await {
        diagnostic::error!("management copy cleanup: {}", error.report());
    }
}

pub(crate) async fn relay(
    state: ApiState,
    id: AttemptId,
    staging: PathBuf,
    request: CopyRequest,
    stream: hyper::upgrade::Upgraded,
) -> Result<()> {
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
            capsid_protocol::copy::Request {
                version: capsid_protocol::VERSION,
                attempt_id: id,
                request_id: request.request_id,
                action: request.action,
            },
            &control,
            cancel,
        )
    })
    .await
    .map_err(Error::from)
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
    fn ready(&self) -> Result<Channel> {
        self.handle.block_on(wait_ready(&self.state, self.id))
    }

    fn finish(&self, _receipt: Option<&capsid_protocol::copy::Receipt>) -> Result<()> {
        self.handle.block_on(close_and_wait(&self.state, self.id))
    }
}

async fn wait_ready(state: &ApiState, id: AttemptId) -> Result<Channel> {
    capsid_host::poll_until_async(STARTUP_TIMEOUT, POLL_INTERVAL, || async move {
        match management_state(state, id).await? {
            management::State::Ready { channel, .. } => Ok(Some(channel)),
            management::State::Terminated { error } => {
                Err(Error::internal(error.unwrap_or_else(|| {
                    "file-management guest exited before transfer".to_owned()
                })))
            }
            management::State::Pending => Ok(None),
        }
    })
    .await?
    .ok_or_else(|| Error::timed_out("file-management startup timed out"))
}

async fn close_and_wait(state: &ApiState, id: AttemptId) -> Result<()> {
    state
        .call(DisposeManagement {
            attempt: id,
            disposal: management::Disposal::Retain,
        })
        .await?;
    capsid_host::poll_until_async(STOP_TIMEOUT, POLL_INTERVAL, || async move {
        match management_state(state, id).await? {
            management::State::Terminated { error: None } => Ok(Some(())),
            management::State::Terminated {
                error: Some(message),
            } => Err(Error::internal(message)),
            _ => Ok(None),
        }
    })
    .await?
    .ok_or_else(|| Error::timed_out("file-management termination timed out"))
}

async fn management_state(state: &ApiState, id: AttemptId) -> Result<management::State> {
    state.call(InspectManagement { attempt: id }).await
}
