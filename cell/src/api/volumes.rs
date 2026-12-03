use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::{get, post},
};
use cell_model::{
    IdempotentRequest,
    api::route,
    relocation::MoveRequest,
    volume::{
        CreateRequest, Inspection, Volume,
        backup::{self, Backup, PolicyRequest, RestoreRequest},
    },
};
use serde::Deserialize;

use super::{ApiState, control::volumes as control};
use crate::error::Result;

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Volume>> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Volume>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Volume>> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn relocate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Volume>> {
    state
        .call(control::Move { target, request })
        .await
        .map(Json)
}

pub(crate) async fn create_backup(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<backup::CreateRequest>,
) -> Result<Json<Backup>> {
    state
        .call(control::CreateBackup { target, request })
        .await
        .map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupQuery {
    volume: Option<String>,
}

pub(crate) async fn list_backups(
    State(state): State<ApiState>,
    Query(query): Query<BackupQuery>,
) -> Result<Json<Vec<Backup>>> {
    state
        .call(control::ListBackups {
            volume: query.volume,
        })
        .await
        .map(Json)
}

pub(crate) async fn volume_backups(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Vec<Backup>>> {
    state
        .call(control::ListBackups {
            volume: Some(target),
        })
        .await
        .map(Json)
}

pub(crate) async fn inspect_backup(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Backup>> {
    state.call(control::GetBackup { target }).await.map(Json)
}

pub(crate) async fn remove_backup(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Backup>> {
    state
        .call(control::RemoveBackup {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn restore(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RestoreRequest>,
) -> Result<Json<Volume>> {
    state
        .call(control::Restore { target, request })
        .await
        .map(Json)
}

pub(crate) async fn backup_policy(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<PolicyRequest>,
) -> Result<Json<Volume>> {
    state
        .call(control::SetPolicy { target, request })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::VOLUMES, get(list).post(create))
        .route(route::VOLUME, get(inspect))
        .route(route::VOLUME_REMOVE, post(remove))
        .route(route::VOLUME_MOVE, post(relocate))
        .route(
            route::VOLUME_BACKUPS,
            get(volume_backups).post(create_backup),
        )
        .route(route::VOLUME_RESTORE, post(restore))
        .route(route::VOLUME_BACKUP_POLICY, post(backup_policy))
        .route(route::BACKUPS, get(list_backups))
        .route(route::BACKUP, get(inspect_backup))
        .route(route::BACKUP_REMOVE, post(remove_backup))
}
