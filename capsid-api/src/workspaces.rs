use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::Path,
    response::Response,
    routing::{get, post},
};
use capsid_attachment::workspace::Source;
use capsid_error::Result;
use capsid_host::net;
use capsid_model::{
    IdempotentRequest, WorkspaceAttachmentId,
    api::route,
    workspace::{AttachRequest, Attachment, CreateRequest, DetachRequest, Inspection, Workspace},
};
use capsid_workspace_host::data;

use super::{ApiState, Error, control::workspaces as control, switching_protocols};

const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

const DATA_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn create(
    state: ApiState,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Workspace>> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Workspace>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn attach(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<AttachRequest>,
) -> Result<Json<Attachment>> {
    state
        .call(control::Attach { target, request })
        .await
        .map(Json)
}

pub(crate) async fn attachment(
    state: ApiState,
    Path(id): Path<WorkspaceAttachmentId>,
) -> Result<Json<Attachment>> {
    state.call(control::GetAttachment { id }).await.map(Json)
}

pub(crate) async fn detach(
    state: ApiState,
    Path(id): Path<WorkspaceAttachmentId>,
    Json(request): Json<DetachRequest>,
) -> Result<Json<Attachment>> {
    state.call(control::Detach { id, request }).await.map(Json)
}

pub(crate) async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Workspace>> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn data(state: ApiState, mut request: axum::extract::Request) -> Result<Response> {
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
            _ = net::relay_until_eof(&mut wire, &mut backend) => {},
        }
    });
    Ok(switching_protocols(data::PROTOCOL))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::WORKSPACE_DATA, post(data))
        .route(route::WORKSPACES, get(list).post(create))
        .route(route::WORKSPACE, get(inspect))
        .route(route::WORKSPACE_ATTACH, post(attach))
        .route(route::WORKSPACE_REMOVE, post(remove))
        .route(route::WORKSPACE_ATTACHMENT, get(attachment))
        .route(route::WORKSPACE_DETACH, post(detach))
}
