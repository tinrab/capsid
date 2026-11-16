use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, header},
    routing::{get, post, put},
};
use cell_image::MAX_SOURCE_BYTES;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use super::{Action, ApiState, ImageAction, InstanceAction, transfer};
use crate::{
    domain::{PreparationId, RequestId, TransferId},
    error::{Error, Result},
    image,
    preparation::ImportRequest,
    pruning::PruneRequest,
    pull::PullRequest,
    storage::{ObjectSpec, Upload, WriterKind},
};

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) async fn upload(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<ArtifactReceipt>, Error> {
    tokio::time::timeout(UPLOAD_TIMEOUT, receive_artifact(state, id, headers, body))
        .await
        .map_err(|_| Error::timed_out("artifact upload deadline expired"))?
}

#[derive(Serialize)]
pub(crate) struct ArtifactReceipt {
    artifact: String,

    transfer: TransferId,

    expires_ms: u64,
}

async fn receive_artifact(
    state: ApiState,
    id: String,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<ArtifactReceipt>, Error> {
    if !image::valid_content_id(&id) {
        return Err(Error::invalid("invalid artifact content ID"));
    }

    let length: u64 = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| Error::invalid("artifact uploads require Content-Length"))?;
    if length == 0 || length > MAX_SOURCE_BYTES {
        return Err(Error::invalid("artifact must contain 1 byte to 4 GiB"));
    }

    let permit = Arc::clone(&state.uploads)
        .try_acquire_owned()
        .map_err(|_| Error::busy("artifact upload limit reached"))?;
    let transfer = transfer(&headers)?.unwrap_or_else(TransferId::new);
    let object = ObjectSpec {
        digest: format!("sha256:{id}").parse()?,
        bytes: length,
    };
    let cache = state.cache.clone();
    let reused = object.clone();
    let (upload, permit) = tokio::task::spawn_blocking(move || {
        Upload::reuse(&cache, transfer, &reused).map(|upload| (upload, permit))
    })
    .await??;
    let (upload, permit) = match upload {
        Some(upload) => (upload, permit),
        None => stage(&state, transfer, object, permit).await?,
    };
    let receipt = upload.receive(body.into_data_stream(), permit).await?;
    Ok(Json(ArtifactReceipt {
        artifact: id,
        transfer: receipt.transfer,
        expires_ms: receipt.expires_ms,
    }))
}

async fn stage(
    state: &ApiState,
    transfer: TransferId,
    object: ObjectSpec,
    permit: OwnedSemaphorePermit,
) -> Result<(Upload, OwnedSemaphorePermit)> {
    let (reply, allocation) = oneshot::channel();
    let _ = state
        .call(Action::Instance(InstanceAction::ReserveUpload {
            bytes: object.bytes,
            reply,
        }))
        .await?;
    let allocation = allocation
        .await
        .map_err(|_| Error::internal("upload admission ended before allocation"))?;
    let cache = state.cache.clone();
    let root = Arc::clone(&state.root);
    // The promise follows this task even if its async caller cancels.
    tokio::task::spawn_blocking(move || {
        let upload = Upload::stage(&cache, &root, transfer, &object, |file| {
            allocation.preallocate(file)
        })?;
        Ok((upload, permit))
    })
    .await?
}

pub(crate) async fn pull_image(
    State(state): State<ApiState>,
    Json(request): Json<PullRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Pull { request }))
        .await
}

pub(crate) async fn pull_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::PullStatus { request_id: id }))
        .await
}

pub(crate) async fn import_image(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<ImportRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Import {
            request,
            transfer: transfer(&headers)?,
        }))
        .await
}

pub(crate) async fn prune(
    State(state): State<ApiState>,
    Json(request): Json<PruneRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Prune { request }))
        .await
}

pub(crate) async fn prune_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::PruneStatus { request_id: id }))
        .await
}

pub(crate) async fn image_list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Image(ImageAction::List)).await
}

pub(crate) async fn image_inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Get { target: name }))
        .await
}

pub(crate) async fn preparation(
    State(state): State<ApiState>,
    Path(id): Path<PreparationId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Preparation { id }))
        .await
}

#[derive(Serialize)]
pub(crate) struct ImportReceipt {
    image: String,

    transfer: TransferId,
}

pub(crate) async fn import(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ImportReceipt>, Error> {
    let transfer = transfer(&headers)?.unwrap_or_else(TransferId::new);
    let response_id = target.clone();
    let root = Arc::clone(&state.root);
    let cache = state.cache.clone();
    let permit = Arc::clone(&state.uploads)
        .try_acquire_owned()
        .map_err(|_| Error::busy("cache transfer concurrency limit reached"))?;
    tokio::task::spawn_blocking(move || -> Result<()> {
        let _permit = permit;
        let (objects, manifest) = image::manifest_requirements(&target, &body)?;
        let writer = cache.reserve(transfer, objects, Some(manifest), WriterKind::Transfer)?;
        image::import_manifest(&root, &target, &body, &writer)?;
        writer.finish()?;
        Ok(())
    })
    .await??;
    Ok(Json(ImportReceipt {
        image: response_id,
        transfer,
    }))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/image-imports", post(import_image))
        .route("/v1/image-catalog", get(image_list))
        .route("/v1/image-catalog/{*name}", get(image_inspect))
        .route("/v1/image-pulls", post(pull_image))
        .route("/v1/image-pulls/{id}", get(pull_status))
        .route("/v1/image-preparations/{id}", get(preparation))
        .route("/v1/cache/prunes", post(prune))
        .route("/v1/cache/prunes/{id}", get(prune_status))
        .route("/v1/artifacts/{id}", put(upload))
        .route("/v1/images/{id}", post(import))
}
