use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::{DefaultBodyLimit, Path, Query},
    handler::Handler as _,
    routing::{get, post},
};
use capsid_core::units::bytes_usize;
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_host::net::read_body;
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
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::datasets as control,
};

const PIECE_TIMEOUT: Duration = Duration::from_secs(120);

// A manifest, with room for the request around it.
const MAX_MANIFEST_BODY_BYTES: usize = MAX_MANIFEST_BYTES + 1024;

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Dataset>> {
    state.reply(control::Create { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Dataset>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn share(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ShareRequest>,
) -> Result<Json<Dataset>> {
    state.reply(control::Share { target, request }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Dataset>> {
    state.reply(control::Remove { target, request }).await
}

// The files of the new version that were not sent yet.
async fn missing(
    state: ApiState,
    Path(target): Path<String>,
    Json(manifest): Json<Manifest>,
) -> Result<Json<Vec<Missing>>> {
    let control::Checked {
        dataset: record,
        manifest,
    } = state.call(control::Check { target, manifest }).await?;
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
    let control::Admitted {
        dataset: record,
        most,
    } = state
        .call(control::Receive {
            target,
            file: file.clone(),
        })
        .await?;
    capsid_host::with_deadline(PIECE_TIMEOUT, "dataset upload", async move {
        let piece = read_body(body, bytes_usize(CHUNK_BYTES), "a piece of a file").await?;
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
    let found: Inspection = state.call(control::Get { target }).await?;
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
    task::spawn_blocking(move || {
        dataset::read(
            &root,
            &key,
            piece.file.as_ref(),
            piece.offset,
            bytes_usize(CHUNK_BYTES),
        )
    })
    .await?
}

async fn publish(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PublishRequest>,
) -> Result<Json<Version>> {
    // The manifest is stored before the version that names it.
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
            post(missing.layer(DefaultBodyLimit::max(MAX_MANIFEST_BODY_BYTES))),
        )
        .route(
            route::DATASET_FILES,
            record(ObjectKind::Dataset),
            get(read).put(receive),
        )
        .route(
            route::DATASET_VERSIONS,
            record(ObjectKind::Dataset),
            post(publish.layer(DefaultBodyLimit::max(MAX_MANIFEST_BODY_BYTES))),
        )
}
