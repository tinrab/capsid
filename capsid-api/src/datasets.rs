use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    body::{self, Body},
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_core::units::MIB;
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_model::{
    Validate,
    access::ObjectKind,
    api::route,
    dataset::{
        CHUNK_BYTES, CreateRequest, Dataset, Inspection, MAX_MANIFEST_BYTES, Manifest, Missing,
        Piece, PublishRequest, RemoveRequest, ShareRequest, Version,
    },
};
use capsid_protocol::ContentDigest;
use serde::de::DeserializeOwned;
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::datasets as control,
    conversion::to_usize,
};

const PIECE_TIMEOUT: Duration = Duration::from_secs(120);

// Room for the request around a manifest.
const REQUEST_OVERHEAD_BYTES: usize = 1024;

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Dataset>> {
    state.reply(control::Create { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Dataset>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Inspect { target }).await
}

async fn share(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ShareRequest>,
) -> Result<Json<Dataset>> {
    state
        .reply(control::Share {
            target,
            shared: request.shared,
        })
        .await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Dataset>> {
    state
        .reply(control::Remove {
            target,
            version: request.version,
        })
        .await
}

// A request that holds a manifest is larger than others may be.
async fn large<T: DeserializeOwned>(body: Body) -> Result<T> {
    let bytes = body::to_bytes(body, MAX_MANIFEST_BYTES + REQUEST_OVERHEAD_BYTES)
        .await
        .map_err(|_| Error::quota_exceeded("the list of a dataset's files is too long"))?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid dataset request").with_source(error))
}

// The files of the new version that were not sent yet.
async fn missing(
    state: ApiState,
    Path(target): Path<String>,
    body: Body,
) -> Result<Json<Vec<Missing>>> {
    let manifest: Manifest = large(body).await?;
    manifest.validate()?;
    let (record, manifest) = state.call(control::Check { target, manifest }).await?;
    let root = Arc::clone(&state.root);
    let missing =
        task::spawn_blocking(move || dataset::missing(&root, record.project, &manifest)).await??;
    Ok(Json(missing))
}

// Adds a piece to a file and answers how much of it is here.
async fn receive(
    state: ApiState,
    Path(target): Path<String>,
    Query(file): Query<Missing>,
    body: Body,
) -> Result<Json<u64>> {
    let (record, most) = state
        .call(control::Receive {
            target,
            file: file.clone(),
        })
        .await?;
    capsid_host::with_deadline(PIECE_TIMEOUT, "dataset upload", async move {
        let piece = body::to_bytes(body, to_usize(CHUNK_BYTES, "dataset piece limit")?)
            .await
            .map_err(|_| {
                Error::quota_exceeded(format!(
                    "a piece of a file exceeds {} MiB",
                    CHUNK_BYTES / MIB
                ))
            })?;
        let permit = state.session(&state.uploads, "dataset upload")?;
        let root = Arc::clone(&state.root);
        let held = task::spawn_blocking(move || {
            let _permit = permit;
            dataset::receive(&root, record.project, &file, &piece, most)
        })
        .await??;
        Ok(Json(held))
    })
    .await?
}

// The key of one of the dataset's versions, so nothing else of the project is
// read through it.
pub(crate) async fn version(
    state: &ApiState,
    target: String,
    manifest: ContentDigest,
) -> Result<dataset::Key> {
    let found: Inspection = state.call(control::Inspect { target }).await?;
    if !found
        .versions
        .iter()
        .any(|version| version.manifest == manifest)
    {
        return Err(Error::not_found("the dataset has no such version"));
    }

    Ok(dataset::Key {
        project: found.dataset.project,
        manifest,
    })
}

// A piece of a version that a client downloads: its manifest, or one of the
// files the manifest lists.
async fn read(
    state: ApiState,
    Path(target): Path<String>,
    Query(piece): Query<Piece>,
) -> Result<Vec<u8>> {
    let key = version(&state, target, piece.manifest).await?;
    let root = Arc::clone(&state.root);
    let limit = to_usize(CHUNK_BYTES, "dataset piece limit")?;
    task::spawn_blocking(move || {
        dataset::read(&root, &key, piece.file.as_ref(), piece.offset, limit)
    })
    .await?
}

async fn publish(state: ApiState, Path(target): Path<String>, body: Body) -> Result<Json<Version>> {
    let request: PublishRequest = large(body).await?;
    request.manifest.validate()?;
    let record = state.call(control::Find { target }).await?;
    let root = Arc::clone(&state.root);
    let manifest = task::spawn_blocking(move || {
        dataset::store_manifest(&root, record.project, &request.manifest).map(|_| request.manifest)
    })
    .await??;
    state
        .reply(control::Publish {
            request_id: request.request_id,
            dataset: record.id,
            manifest,
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::DATASETS,
            collection(ObjectKind::Dataset),
            get(list).post(create),
        )
        .route(route::DATASET, record(ObjectKind::Dataset), get(inspect))
        .route(
            route::DATASET_SHARE,
            record(ObjectKind::Dataset),
            post(share),
        )
        .route(
            route::DATASET_REMOVE,
            record(ObjectKind::Dataset),
            post(remove),
        )
        .route(
            route::DATASET_MISSING,
            record(ObjectKind::Dataset),
            post(missing),
        )
        .route(
            route::DATASET_FILES,
            record(ObjectKind::Dataset),
            get(read).put(receive),
        )
        .route(
            route::DATASET_VERSIONS,
            record(ObjectKind::Dataset),
            post(publish),
        )
}
