use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, State},
    response::Response,
    routing::{get, post},
};
use serde_json::Value;

use super::{Action, ApiState, Error, WorkspaceAction, switching_protocols};
use crate::{
    domain::{IdempotentRequest, WorkspaceAttachmentId},
    error::Result,
    workspace::{AttachRequest, CreateRequest, DetachRequest, data::Source},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workspace(WorkspaceAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Workspace(WorkspaceAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workspace(WorkspaceAction::Get { target }))
        .await
}

pub(crate) async fn attach(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<AttachRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workspace(WorkspaceAction::Attach {
            target,
            request,
        }))
        .await
}

pub(crate) async fn attachment(
    State(state): State<ApiState>,
    Path(id): Path<WorkspaceAttachmentId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workspace(WorkspaceAction::Attachment { id }))
        .await
}

pub(crate) async fn detach(
    State(state): State<ApiState>,
    Path(id): Path<WorkspaceAttachmentId>,
    Json(request): Json<DetachRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workspace(WorkspaceAction::Detach { id, request }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workspace(WorkspaceAction::Remove {
            target,
            request_id: request.request_id,
        }))
        .await
}

pub(crate) async fn data(
    State(state): State<ApiState>,
    mut request: axum::extract::Request,
) -> Result<Response, Error> {
    use crate::workspace::data;
    data::require_upgrade(request.headers())?;
    let upgrade = hyper::upgrade::on(&mut request);
    let body = axum::body::to_bytes(request.into_body(), 4096).await?;
    let source: Source = serde_json::from_slice(&body)?;
    let permit = state.cluster.attachments.data_permit(source.grant)?;
    let plan: data::Plan = serde_json::from_value(
        state
            .call(Action::Workspace(WorkspaceAction::Data { source }))
            .await?
            .0,
    )?;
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
                if let Err(error) = state
                    .call(Action::Workspace(WorkspaceAction::DataCheck { source }))
                    .await
                {
                    break Err::<(), Error>(error);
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
    Ok(switching_protocols(data::PROTOCOL))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/workspace-data", post(data))
        .route("/v1/workspaces", get(list).post(create))
        .route("/v1/workspaces/{target}", get(inspect))
        .route("/v1/workspaces/{target}/attach", post(attach))
        .route("/v1/workspaces/{target}/remove", post(remove))
        .route("/v1/workspace-attachments/{id}", get(attachment))
        .route("/v1/workspace-attachments/{id}/detach", post(detach))
}
