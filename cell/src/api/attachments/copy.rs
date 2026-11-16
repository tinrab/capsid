use std::{io, path::PathBuf, sync::Arc, time::Duration};

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use cell_protocol::copy;
use hyper::upgrade::Upgraded;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{OwnedSemaphorePermit, oneshot},
};

use super::{Client, UPGRADE_TIMEOUT};
use crate::{
    api::{
        Action, ApiState, CopyRequest, CopyTarget, FILES_PROTOCOL, GuestEndpoint, InstanceAction,
        Message, client_disconnected, files, proxy_session, switching_protocols,
    },
    cluster::attachments::{self as transport, Operation, Target},
    domain::AttemptId,
    error::{Error, Result},
    host, reason,
    runtime::CopyOpening,
};

const STOPPED_WAIT: Duration = Duration::from_secs(5);
const STOPPED_POLL_INTERVAL: Duration = Duration::from_millis(50);
const REMOTE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const FAILURE_REPORT_TIMEOUT: Duration = Duration::from_secs(2);
const MANAGEMENT_ACCEPT_TIMEOUT: Duration = Duration::from_secs(35);
const MANAGEMENT_ACCEPT_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) async fn open_copy(
    state: ApiState,
    target: String,
    request: CopyRequest,
    client: Client,
    permit: OwnedSemaphorePermit,
) -> Result<Response> {
    let mut selected = target;
    let deadline = tokio::time::Instant::now() + STOPPED_WAIT;
    loop {
        let target: CopyTarget = serde_json::from_value(
            state
                .call(Action::Instance(InstanceAction::CopyEndpoint {
                    target: selected.clone(),
                    request: request.clone(),
                }))
                .await?
                .0,
        )?;
        match target {
            CopyTarget::Complete { receipt } => {
                return Ok(Json(copy::Response::Complete { receipt }).into_response());
            }
            CopyTarget::ManagedRemote { target } => {
                return managed_remote(state, target, request, client, permit).await;
            }
            CopyTarget::Remote { target } => {
                return remote(&state, target, request, client, permit).await;
            }
            CopyTarget::Running { endpoint } => {
                return local(endpoint, request, client, permit).await;
            }
            CopyTarget::Managed { attempt, staging } => {
                return Ok(managed_local(
                    state, attempt, staging, request, client, permit,
                ));
            }
            CopyTarget::Waiting { instance } => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(Error::conflict(
                        "application VM termination is still pending; copy has not started",
                    ));
                }

                // Pin the first resolved instance while waiting. Name reuse
                // cannot redirect a delayed copy into another instance.
                selected = instance.to_string();
                tokio::time::sleep(STOPPED_POLL_INTERVAL).await;
            }
        }
    }
}

fn answered(response: copy::Response) -> Response {
    let status = match response {
        copy::Response::Complete { .. } | copy::Response::Ready => StatusCode::OK,
        copy::Response::Uncertain { .. } => StatusCode::CONFLICT,
        copy::Response::Rejected { .. } => StatusCode::UNPROCESSABLE_ENTITY,
    };
    (status, Json(response)).into_response()
}

async fn local(
    endpoint: GuestEndpoint,
    request: CopyRequest,
    client: Client,
    permit: OwnedSemaphorePermit,
) -> Result<Response> {
    let opening = endpoint
        .channel
        .open_copy(
            endpoint.attempt,
            request.request_id.to_string(),
            request.action,
        )
        .await?;
    Ok(match opening {
        CopyOpening::Ready(guest) => {
            client.relay(guest, permit, Some(copy::DEADLINE), FILES_PROTOCOL)
        }
        CopyOpening::Answered(response) => answered(response),
    })
}

async fn remote(
    state: &ApiState,
    target: Target,
    request: CopyRequest,
    client: Client,
    permit: OwnedSemaphorePermit,
) -> Result<Response> {
    let operation = Operation::Copy {
        request_id: request.request_id.to_string(),
        action: request.action,
    };
    if let Some(plan) = state.relay_plan(target.node, client.proxy).await? {
        return state
            .delegate(plan, target, operation, Box::new(permit))
            .await;
    }

    let mut channel = state.cluster.attachments.open(target, operation).await?;
    let response: copy::Response = host::with_deadline(
        REMOTE_HANDSHAKE_TIMEOUT,
        "remote copy handshake (retry the original request identity to inspect its outcome)",
        transport::read(&mut channel),
    )
    .await??;
    match response {
        copy::Response::Ready => {
            Ok(client.relay(channel, permit, Some(copy::DEADLINE), FILES_PROTOCOL))
        }
        copy::Response::Complete { ref receipt } => {
            if receipt.request_id != request.request_id.to_string() {
                return Err(Error::internal("remote copy receipt identity mismatch"));
            }

            acknowledge(&mut channel, receipt).await?;
            Ok(answered(response))
        }
        copy::Response::Uncertain { .. } | copy::Response::Rejected { .. } => {
            Ok(answered(response))
        }
    }
}

async fn acknowledge(channel: &mut transport::Channel, receipt: &copy::Receipt) -> Result<()> {
    let mut bytes = Vec::new();
    cell_protocol::write_frame(
        &mut bytes,
        &copy::Ack {
            request_id: receipt.request_id.clone(),
        },
    )?;
    channel.write_all(&bytes).await?;
    channel.shutdown().await?;
    let mut trailing = [0; 1];
    let count = host::with_deadline(
        REMOTE_HANDSHAKE_TIMEOUT,
        "remote copy receipt acknowledgement",
        channel.read(&mut trailing),
    )
    .await??;
    if count != 0 {
        return Err(Error::internal(
            "unexpected bytes after remote copy receipt",
        ));
    }
    Ok(())
}

fn managed_local(
    state: ApiState,
    attempt: AttemptId,
    staging: PathBuf,
    request: CopyRequest,
    client: Client,
    permit: OwnedSemaphorePermit,
) -> Response {
    tokio::spawn(async move {
        let _permit = permit;
        match tokio::time::timeout(UPGRADE_TIMEOUT, client.upgrade).await {
            Ok(Ok(upgraded)) => {
                if let Err(error) = files::relay(state, attempt, staging, request, upgraded).await {
                    eprintln!("managed copy: {error}");
                }
            }
            _ => files::abandon(&state, attempt).await,
        }
    });
    switching_protocols(FILES_PROTOCOL)
}

struct ManagementScope {
    state: ApiState,
    id: AttemptId,
}

impl Drop for ManagementScope {
    fn drop(&mut self) {
        let (reply, _) = oneshot::channel();
        if self
            .state
            .sender
            .try_send(Message::Api {
                action: Box::new(Action::Instance(InstanceAction::ManagementClose {
                    attempt: self.id,
                })),
                reply,
            })
            .is_err()
        {
            eprintln!("remote management close remains pending until grant expiry");
        }
        if let Ok(mut active) = self.state.management_attachments.lock() {
            active.remove(&self.id);
        }
    }
}

fn management_scope(state: ApiState, id: AttemptId) -> Result<ManagementScope> {
    if !state
        .management_attachments
        .lock()
        .map_err(|_| Error::internal("management attachment ownership is unavailable"))?
        .insert(id)
    {
        return Err(Error::busy(
            "copy request already has an active attachment; retry its original identity after it ends",
        ));
    }
    Ok(ManagementScope {
        state: state.clone(),
        id,
    })
}

async fn managed_remote(
    state: ApiState,
    target: Target,
    request: CopyRequest,
    client: Client,
    permit: OwnedSemaphorePermit,
) -> Result<Response> {
    let scope = management_scope(state.clone(), target.attempt)?;
    if let Some(plan) = state.relay_plan(target.node, client.proxy).await? {
        let operation = Operation::ManagedCopy {
            request_id: request.request_id.to_string(),
            action: request.action,
        };
        return state
            .delegate(plan, target, operation, Box::new((permit, scope)))
            .await;
    }

    tokio::spawn(async move {
        let _permit = permit;
        let _scope = scope;
        let broker = Arc::clone(&state.cluster.attachments);
        let work = async {
            let Ok(Ok(upgraded)) = tokio::time::timeout(UPGRADE_TIMEOUT, client.upgrade).await
            else {
                return;
            };
            let handshake = open_managed(&state, target, &request);
            let backend = tokio::select! {
                result = handshake => result,
                _ = client_disconnected(Arc::clone(&client.peer)) => return,
            };
            match backend {
                Ok(channel) => {
                    let _ = tokio::time::timeout(
                        copy::DEADLINE,
                        proxy_session(upgraded, channel, client.peer),
                    )
                    .await;
                }
                Err(error) => report_failure(upgraded, &request.action, &error).await,
            }
        };
        tokio::select! {
            _ = broker.stopped() => {}
            _ = work => {}
        }
    });
    Ok(switching_protocols(FILES_PROTOCOL))
}

async fn open_managed(
    state: &ApiState,
    target: Target,
    request: &CopyRequest,
) -> Result<transport::Channel> {
    host::poll_until_async(
        MANAGEMENT_ACCEPT_TIMEOUT,
        MANAGEMENT_ACCEPT_INTERVAL,
        || async {
            let accepted: bool = serde_json::from_value(
                state
                    .call(Action::Instance(InstanceAction::ManagementAccepted {
                        attempt: target.attempt,
                    }))
                    .await?
                    .0,
            )?;
            Ok::<_, Error>(accepted.then_some(()))
        },
    )
    .await?
    .ok_or_else(|| Error::timed_out("worker acceptance of management ownership timed out"))?;

    let mut channel = state
        .cluster
        .attachments
        .open(
            target,
            Operation::ManagedCopy {
                request_id: request.request_id.to_string(),
                action: request.action.clone(),
            },
        )
        .await?;
    let response: copy::Response = host::with_deadline(
        copy::DEADLINE,
        "management asset or guest startup",
        transport::read(&mut channel),
    )
    .await??;
    match response {
        copy::Response::Ready => Ok(channel),
        copy::Response::Rejected { message } | copy::Response::Uncertain { message } => {
            Err(Error::internal(message))
        }
        copy::Response::Complete { .. } => {
            Err(Error::internal("unexpected management handshake receipt"))
        }
    }
}

// Tells the client why the copy failed in the form its action expects.
async fn report_failure(upgraded: Upgraded, action: &copy::Action, error: &Error) {
    let mut bytes = Vec::new();
    let message = reason::of(error);
    let encoded = match action {
        copy::Action::Upload { .. } => {
            cell_protocol::write_frame(&mut bytes, &copy::Response::Rejected { message })
        }
        copy::Action::Download { .. } => cell_files::Snapshot::send_failure(&mut bytes, &message),
    };
    if encoded.is_err() {
        return;
    }

    let mut wire = hyper_util::rt::TokioIo::new(upgraded);
    let _ = tokio::time::timeout(FAILURE_REPORT_TIMEOUT, async {
        wire.write_all(&bytes).await?;
        wire.shutdown().await?;
        let mut discard = [0; 4096];
        while wire.read(&mut discard).await? > 0 {}
        Ok::<(), io::Error>(())
    })
    .await;
}
