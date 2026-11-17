use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, State},
    response::Response,
    routing::{get, post},
};
use cell_model::{IdempotentRequest, WorkspaceAttachmentId};

use super::{ApiState, Error, control::workspaces as control, switching_protocols};
use crate::{
    client::route,
    error::Result,
    workspace::{
        AttachRequest, Attachment, CreateRequest, DetachRequest, Inspection, Workspace,
        data::{self, Source},
    },
};

const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

const DATA_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Workspace>, Error> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Workspace>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn attach(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<AttachRequest>,
) -> Result<Json<Attachment>, Error> {
    state
        .call(control::Attach { target, request })
        .await
        .map(Json)
}

pub(crate) async fn attachment(
    State(state): State<ApiState>,
    Path(id): Path<WorkspaceAttachmentId>,
) -> Result<Json<Attachment>, Error> {
    state.call(control::GetAttachment { id }).await.map(Json)
}

pub(crate) async fn detach(
    State(state): State<ApiState>,
    Path(id): Path<WorkspaceAttachmentId>,
    Json(request): Json<DetachRequest>,
) -> Result<Json<Attachment>, Error> {
    state.call(control::Detach { id, request }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Workspace>, Error> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn data(
    State(state): State<ApiState>,
    mut request: axum::extract::Request,
) -> Result<Response, Error> {
    data::require_upgrade(request.headers())?;
    let upgrade = hyper::upgrade::on(&mut request);
    let body = axum::body::to_bytes(request.into_body(), 4096).await?;
    let source: Source = serde_json::from_slice(&body)?;
    let permit = state.cluster.attachments.data_permit(source.grant)?;
    let plan = state.call(control::DataPlan { source }).await?;
    let mut backend = data::backend(plan, Arc::clone(&state.cluster.attachments)).await?;
    let broker = Arc::clone(&state.cluster.attachments);
    broker.tasks.spawn(async move {
        let _permit = permit;
        let Ok(Ok(upgraded)) = tokio::time::timeout(UPGRADE_TIMEOUT, upgrade).await else {
            return;
        };
        let mut wire = hyper_util::rt::TokioIo::new(upgraded);
        let monitor = async {
            loop {
                if let Err(error) = state.call(control::DataCheck { source }).await {
                    break Err::<(), Error>(error);
                }

                tokio::time::sleep(DATA_CHECK_INTERVAL).await;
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
        .route(route::WORKSPACES, get(list).post(create))
        .route("/v1/workspaces/{target}", get(inspect))
        .route("/v1/workspaces/{target}/attach", post(attach))
        .route("/v1/workspaces/{target}/remove", post(remove))
        .route("/v1/workspace-attachments/{id}", get(attachment))
        .route("/v1/workspace-attachments/{id}/detach", post(detach))
}
