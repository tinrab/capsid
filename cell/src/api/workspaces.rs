//! Workspace mutations use the protected controller management channel.

use super::{Action, ApiError, ApiState};
use crate::{
    domain::WorkspaceAttachmentId,
    workspace::{AttachRequest, CreateRequest, DetachRequest, RemoveRequest, data::Source},
};
use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::StatusCode,
    response::Response,
};
use serde_json::Value;
use std::{io, sync::Arc, time::Duration};

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(input): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::WorkspaceCreate(input)).await
}

pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Workspaces).await
}

pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Workspace(target)).await
}

pub(super) async fn attach(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(input): Json<AttachRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::WorkspaceAttach(target, input)).await
}

pub(super) async fn attachment(
    State(state): State<ApiState>,
    Path(id): Path<WorkspaceAttachmentId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::WorkspaceAttachment(id)).await
}

pub(super) async fn detach(
    State(state): State<ApiState>,
    Path(id): Path<WorkspaceAttachmentId>,
    Json(input): Json<DetachRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::WorkspaceDetach(id, input)).await
}

pub(super) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(input): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::WorkspaceRemove(target, input.request_id))
        .await
}

pub(super) async fn data(
    State(state): State<ApiState>,
    mut request: axum::extract::Request,
) -> Result<Response, ApiError> {
    use crate::workspace::data;
    data::require_upgrade(request.headers())?;
    let upgrade = hyper::upgrade::on(&mut request);
    let body = axum::body::to_bytes(request.into_body(), 4096)
        .await
        .map_err(io::Error::other)?;
    let source: Source = serde_json::from_slice(&body).map_err(io::Error::other)?;
    let permit = state.cluster.attachments.data_permit(source.grant)?;
    let plan: data::Plan =
        serde_json::from_value(state.call(Action::WorkspaceData(source)).await?.0)
            .map_err(io::Error::other)?;
    let mut backend = data::backend(plan, Arc::clone(&state.cluster.attachments)).await?;
    let broker = Arc::clone(&state.cluster.attachments);
    broker.tasks.spawn(async move {
        let _permit = permit;
        let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(3), upgrade).await else {
            return;
        };
        let mut wire = hyper_util::rt::TokioIo::new(upgraded);
        let monitor = async {
            loop {
                if let Err(error) = state.call(Action::WorkspaceDataCheck(source)).await {
                    break Err::<(), ApiError>(error);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        tokio::select! {
            _ = state.cluster.attachments.stopped() => {},
            _ = monitor => {},
            _ = data::relay(&mut wire, &mut backend) => {},
        }
    });
    Ok(Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", data::PROTOCOL)
        .body(Body::empty())
        .map_err(io::Error::other)?)
}
