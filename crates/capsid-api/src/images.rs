use std::fs;

use axum::{
    Json,
    body::Body,
    extract::Path,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use capsid_artifact::{ImageBlobs, receive_import};
use capsid_core::range;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_image::{Archive, MAX_SOURCE_BYTES};
use capsid_model::{
    RequestId,
    access::ObjectKind,
    api::route,
    image::{
        ObjectSpec,
        request::{ImageOperation, ImageRequest},
        steps::StepImage,
        version::{
            ImageHistory, ImageInspection, ImageList, NamedImage, PruneRequest, PushReceipt,
            PushRequest, RemoveRequest, RemovedImages, RollbackRequest, ShareRequest, TagRequest,
            Tagged,
        },
    },
};
use capsid_protocol::ContentDigest;
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection},
    control::images as control,
    registry::open_push,
};

// Keeps an archive for the request that imports it next.
async fn upload(
    state: ApiState,
    Path(digest): Path<ContentDigest>,
    headers: HeaderMap,
    body: Body,
) -> Result<StatusCode> {
    let bytes: u64 = net::header(&headers, header::CONTENT_LENGTH, "Content-Length")?
        .ok_or_else(|| Error::invalid("an upload needs a Content-Length"))?;
    range::check("archive size in bytes", bytes, 1..=MAX_SOURCE_BYTES)?;
    let _permit = state.session(&state.uploads, "image upload")?;
    let project = state.call(control::Project).await?;
    let archive = ObjectSpec { digest, bytes };
    receive_import(&state.root, project, &archive, body.into_data_stream()).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn request(
    state: ApiState,
    Json(request): Json<ImageRequest>,
) -> Result<Json<ImageOperation>> {
    state.reply(control::Start { request }).await
}

async fn status(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<ImageOperation>> {
    state.reply(control::Status { id }).await
}

async fn list(state: ApiState) -> Result<Json<ImageList>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(image): Path<String>) -> Result<Json<ImageInspection>> {
    state.reply(control::Get { image }).await
}

async fn history(state: ApiState, Path(name): Path<String>) -> Result<Json<ImageHistory>> {
    state.reply(control::History { name }).await
}

async fn step(state: ApiState, Path(key): Path<ContentDigest>) -> Result<Json<StepImage>> {
    state.reply(control::GetStep { key }).await
}

// Sends an image as an OCI layout in a tar.
async fn export(state: ApiState, Path(image): Path<String>) -> Result<Response> {
    let image = state.call(control::Get { image }).await?.image;
    let blobs = ImageBlobs::of(&state.root);
    let archive = task::spawn_blocking(move || {
        blobs.require(&image)?;
        Ok::<_, Error>(Archive::of_image(&blobs.files(), image.id())?)
    })
    .await??;
    let headers = [
        (
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-tar"),
        ),
        (header::CONTENT_LENGTH, HeaderValue::from(archive.length())),
    ];
    Ok((headers, Body::from_stream(net::read_pieces(archive))).into_response())
}

// Sends an image's configuration and layers, then its manifest under the
// reference's tag.
async fn push(state: ApiState, Json(request): Json<PushRequest>) -> Result<Json<PushReceipt>> {
    let PushRequest { image, reference } = request;
    let image = state.call(control::Get { image }).await?.image;
    let (id, pushed) = (image.id().clone(), image.blobs());
    let blobs = ImageBlobs::of(&state.root);
    let files = blobs.files();
    let (manifest, media_type) = task::spawn_blocking(move || {
        blobs.require(&image)?;
        let files = blobs.files();
        let (_, manifest) = files.manifest(image.id())?;
        Ok::<_, Error>((fs::read(files.path(image.id()))?, manifest.media_type))
    })
    .await??;
    let mut push = open_push(&state, &reference, "image").await?;
    for blob in pushed {
        if blob.digest != id {
            push.session
                .push_blob(&blob.digest, &files.path(&blob.digest), blob.bytes)
                .await?;
        }
    }

    let manifest = push.session.push_manifest(&manifest, &media_type).await?;
    Ok(Json(PushReceipt {
        reference,
        manifest,
    }))
}

async fn share(state: ApiState, Json(request): Json<ShareRequest>) -> Result<Json<NamedImage>> {
    let caller = state.caller()?.clone();
    state.reply(control::Share { caller, request }).await
}

async fn tag(state: ApiState, Json(request): Json<TagRequest>) -> Result<Json<Tagged>> {
    state.reply(control::Tag { request }).await
}

async fn rollback(state: ApiState, Json(request): Json<RollbackRequest>) -> Result<Json<Tagged>> {
    state.reply(control::Rollback { request }).await
}

async fn remove(
    state: ApiState,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<RemovedImages>> {
    state.reply(control::Remove { request }).await
}

async fn prune(state: ApiState, Json(request): Json<PruneRequest>) -> Result<Json<RemovedImages>> {
    state.reply(control::Prune { request }).await
}

pub(crate) fn routes() -> Routes {
    let images = || collection(ObjectKind::Image).on_leader();
    Routes::new()
        .route(route::IMAGES, images(), get(list))
        .route(route::IMAGE, images(), get(inspect))
        .route(route::IMAGE_HISTORY, images(), get(history))
        .route(route::IMAGE_STEP, images(), get(step))
        .route(route::IMAGE_UPLOAD, images(), put(upload))
        .route(route::IMAGE_REQUESTS, images(), post(request))
        .route(route::IMAGE_REQUEST, images(), get(status))
        .route(route::IMAGE_ARCHIVE, images(), get(export))
        .route(route::IMAGE_PUSHES, images(), post(push))
        .route(route::IMAGE_SHARES, images(), post(share))
        .route(route::IMAGE_TAGS, images(), post(tag))
        .route(route::IMAGE_ROLLBACKS, images(), post(rollback))
        .route(route::IMAGE_REMOVALS, images(), post(remove))
        .route(route::IMAGE_PRUNES, images(), post(prune))
}
