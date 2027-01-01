use axum::{
    Json,
    extract::{Path, Query},
    http::HeaderMap,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest,
    access::ObjectKind,
    api::route,
    relocation::MoveRequest,
    volume::{
        CreateRequest, GrowRequest, Inspection, Listed, Volume,
        backup::{self, Backup, PolicyRequest, RestoreRequest},
    },
};
use serde::Deserialize;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::volumes as control,
    kinds,
};

async fn create(
    state: ApiState,
    headers: HeaderMap,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Volume>> {
    let owner = kinds::owner(&state, &headers)?;
    state
        .call_worker(|| control::Create {
            request: request.clone(),
            owner,
        })
        .await
        .map(Json)
}

async fn list(state: ApiState) -> Result<Json<Vec<Listed>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Volume>> {
    state.reply(control::Remove { target, request }).await
}

async fn grow(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<GrowRequest>,
) -> Result<Json<Volume>> {
    state
        .call_worker(|| control::Grow {
            target: target.clone(),
            request: request.clone(),
        })
        .await
        .map(Json)
}

async fn relocate(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Volume>> {
    state
        .call_worker(|| control::Move {
            target: target.clone(),
            request: request.clone(),
        })
        .await
        .map(Json)
}

async fn create_backup(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<backup::CreateRequest>,
) -> Result<Json<Backup>> {
    state.reply(control::CreateBackup { target, request }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupQuery {
    volume: Option<String>,
}

async fn list_backups(
    state: ApiState,
    Query(query): Query<BackupQuery>,
) -> Result<Json<Vec<Backup>>> {
    state
        .reply(control::ListBackups {
            volume: query.volume,
        })
        .await
}

async fn volume_backups(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Backup>>> {
    state
        .reply(control::ListBackups {
            volume: Some(target),
        })
        .await
}

async fn inspect_backup(state: ApiState, Path(target): Path<String>) -> Result<Json<Backup>> {
    state.reply(control::GetBackup { target }).await
}

async fn remove_backup(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Backup>> {
    state.reply(control::RemoveBackup { target, request }).await
}

async fn restore(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RestoreRequest>,
) -> Result<Json<Volume>> {
    state
        .call_worker(|| control::Restore {
            target: target.clone(),
            request: request.clone(),
        })
        .await
        .map(Json)
}

async fn backup_policy(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PolicyRequest>,
) -> Result<Json<Volume>> {
    state.reply(control::SetPolicy { target, request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::VOLUMES,
            collection(ObjectKind::Volume),
            get(list).post(create),
        )
        .route(route::VOLUME, record(ObjectKind::Volume), get(inspect))
        .route(
            route::VOLUME_REMOVE,
            record(ObjectKind::Volume),
            post(remove),
        )
        .route(route::VOLUME_GROW, record(ObjectKind::Volume), post(grow))
        .route(
            route::VOLUME_MOVE,
            record(ObjectKind::Volume),
            post(relocate),
        )
        .route(
            route::VOLUME_BACKUPS,
            record(ObjectKind::Volume),
            get(volume_backups).post(create_backup),
        )
        .route(
            route::VOLUME_RESTORE,
            record(ObjectKind::Volume),
            post(restore),
        )
        .route(
            route::VOLUME_BACKUP_POLICY,
            record(ObjectKind::Volume),
            post(backup_policy),
        )
        .route(
            route::BACKUPS,
            collection(ObjectKind::Backup),
            get(list_backups),
        )
        .route(
            route::BACKUP,
            record(ObjectKind::Backup),
            get(inspect_backup),
        )
        .route(
            route::BACKUP_REMOVE,
            record(ObjectKind::Backup),
            post(remove_backup),
        )
}
