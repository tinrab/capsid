use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, Valid, WorkspaceAttachmentId,
    access::ObjectKind,
    api::route,
    workspace::{AttachRequest, Attachment, CreateRequest, DetachRequest, Inspection, Workspace},
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::workspaces as control,
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Workspace>> {
    let request = Valid::create(request)?;
    state.reply(control::Create { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Workspace>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn attach(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<AttachRequest>,
) -> Result<Json<Attachment>> {
    let request = Valid::create(request)?;
    state.reply(control::Attach { target, request }).await
}

async fn attachment(
    state: ApiState,
    Path(id): Path<WorkspaceAttachmentId>,
) -> Result<Json<Attachment>> {
    state.reply(control::GetAttachment { id }).await
}

async fn detach(
    state: ApiState,
    Path(id): Path<WorkspaceAttachmentId>,
    Json(request): Json<DetachRequest>,
) -> Result<Json<Attachment>> {
    state.reply(control::Detach { id, request }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Workspace>> {
    state.reply(control::Remove { target, request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::WORKSPACES,
            collection(ObjectKind::Workspace),
            get(list).post(create),
        )
        .route(
            route::WORKSPACE,
            record(ObjectKind::Workspace),
            get(inspect),
        )
        .route(
            route::WORKSPACE_ATTACH,
            record(ObjectKind::Workspace),
            post(attach),
        )
        .route(
            route::WORKSPACE_REMOVE,
            record(ObjectKind::Workspace),
            post(remove),
        )
        .route(
            route::WORKSPACE_ATTACHMENT,
            collection(ObjectKind::Workspace),
            get(attachment),
        )
        .route(
            route::WORKSPACE_DETACH,
            collection(ObjectKind::Workspace),
            post(detach),
        )
}
