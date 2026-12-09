use std::sync::Arc;

use axum::{
    Json,
    body::to_bytes,
    extract::{Path, Request},
    response::Response,
    routing::{get, post},
};
use capsid_attachment::workspace::Source;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    IdempotentRequest, WorkspaceAttachmentId,
    access::ObjectKind,
    api::route,
    workspace::{AttachRequest, Attachment, CreateRequest, DetachRequest, Inspection, Workspace},
};
use capsid_workspace_host::data;
use hyper::upgrade;

use crate::{
    ApiState,
    access::{Access, Routes, collection, record},
    control::workspaces as control,
};

const MAX_SOURCE_BYTES: usize = 4096;

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Workspace>> {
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
    state
        .reply(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
}

async fn data(state: ApiState, mut request: Request) -> Result<Response> {
    data::require_upgrade(request.headers())?;
    let upgrade = upgrade::on(&mut request);
    let body = to_bytes(request.into_body(), MAX_SOURCE_BYTES)
        .await
        .map_err(|error| Error::invalid("workspace data source is too large").with_source(error))?;
    let source: Source = serde_json::from_slice(&body)
        .map_err(|error| Error::invalid("invalid workspace data source").with_source(error))?;
    let permit = state.cluster.attachments.data_permit(source.grant)?;
    let plan = state.call(control::DataPlan { source }).await?;
    let broker = Arc::clone(&state.cluster.attachments);
    let backend = data::backend(plan, Arc::clone(&broker)).await?;
    data::relay(&broker, upgrade, backend, permit, move || {
        let state = state.clone();
        async move { state.call(control::DataCheck { source }).await }
    });
    Ok(net::switching_protocols(data::PROTOCOL))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::WORKSPACE_DATA, Access::Internal, post(data))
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
