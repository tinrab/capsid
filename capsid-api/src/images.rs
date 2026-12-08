use std::{fs::File, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::Path,
    http::{HeaderMap, HeaderValue, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use capsid_artifact::{Upload, WriterKind, image};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_image::{ImageLimits, MAX_SOURCE_BYTES, blob_path, published, unpack_transport};
use capsid_model::{
    PreparationId, ProjectId, RequestId, TransferId,
    api::{ARCHIVE_DIGEST_HEADER, ShareRequest, route},
    image::{
        CatalogEntry, ImageInspection, ImportRequest, ObjectSpec, Preparation, PushReceipt,
        PushRequest,
        prune::{PruneOperation, PruneRequest},
        pull::{PullOperation, PullRequest},
    },
};
use capsid_protocol::ContentDigest;
use serde::Serialize;
use tokio_util::io::ReaderStream;

use crate::{
    ApiState,
    control::{images as control, instances::ReserveUpload},
    scratch::Scratch,
    sessions::Permit,
};

const LAYOUT_DIRECTORY: &str = "layout";

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) async fn upload(
    state: ApiState,
    Path(id): Path<ContentDigest>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<ArtifactReceipt>> {
    capsid_host::with_deadline(
        UPLOAD_TIMEOUT,
        "artifact upload",
        receive_artifact(state, id, headers, body),
    )
    .await?
}

#[derive(Serialize)]
pub(crate) struct ArtifactReceipt {
    artifact: ContentDigest,

    transfer: TransferId,

    expires_ms: u64,
}

async fn receive_artifact(
    state: ApiState,
    id: ContentDigest,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<ArtifactReceipt>> {
    let length: u64 = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| Error::invalid("artifact uploads require Content-Length"))?;
    if length == 0 || length > MAX_SOURCE_BYTES {
        return Err(Error::invalid("artifact must contain 1 byte to 4 GiB"));
    }

    let permit = state.session(&state.uploads, "artifact upload")?;
    let transfer = state.transfer(&headers)?.unwrap_or_else(TransferId::new);
    let object = ObjectSpec {
        digest: id.clone(),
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
        expires_ms: receipt.expires_at.as_ms(),
    }))
}

pub(crate) async fn stage(
    state: &ApiState,
    transfer: TransferId,
    object: ObjectSpec,
    permit: Permit,
) -> Result<(Upload, Permit)> {
    let allocation = state
        .call(ReserveUpload {
            bytes: object.bytes,
        })
        .await?;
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

// Sends an image's source archive, an OCI layout tar, as the body.
pub(crate) async fn export_archive(state: ApiState, Path(name): Path<String>) -> Result<Response> {
    let source = state.call(control::Archive { name, push: None }).await?;
    // An open file keeps its bytes even if the cache prunes the archive.
    let file = tokio::fs::File::open(state.root.artifact(&source.archive.digest)).await?;
    let digest = HeaderValue::from_str(&source.archive.digest.to_string())
        .map_err(|error| Error::internal("invalid archive digest header").with_source(error))?;
    Ok((
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-tar"),
            ),
            (
                header::CONTENT_LENGTH,
                HeaderValue::from(source.archive.bytes),
            ),
            (
                header::HeaderName::from_static(ARCHIVE_DIGEST_HEADER),
                digest,
            ),
        ],
        Body::from_stream(ReaderStream::new(file)),
    )
        .into_response())
}

// Uploads an image's configuration and layers, then its manifest under the
// reference's tag.
pub(crate) async fn push_image(
    state: ApiState,
    Json(request): Json<PushRequest>,
) -> Result<Json<PushReceipt>> {
    if request.reference.digest().is_some() {
        return Err(Error::invalid("push an image to a tag, not a digest"));
    }

    let _permit = state.session(&state.uploads, "image push")?;
    let source = state
        .call(control::Archive {
            name: request.name,
            push: Some(request.reference.clone()),
        })
        .await?;
    let (client, credentials) = source
        .registry
        .ok_or_else(|| Error::internal("a push source has no registry client"))?;
    let scratch = Scratch::create(
        &state.root,
        &format!("push-{}", source.archive.digest.hex()),
    )?;
    let layout = scratch.path().join(LAYOUT_DIRECTORY);
    let archive = state.root.artifact(&source.archive.digest);
    let (reference, manifest) = (source.reference, source.manifest);
    let unpacked = layout.clone();
    let image = tokio::task::spawn_blocking(move || -> Result<_> {
        unpack_transport(File::open(archive)?, &unpacked, &ImageLimits::default())?;
        Ok(published(&unpacked, reference.as_deref(), &manifest)?)
    })
    .await??;

    let mut session = client.push_session(request.reference.clone(), credentials.as_ref())?;
    for (digest, size) in &image.blobs {
        session
            .push_blob(digest, &blob_path(&layout, digest), *size)
            .await?;
    }

    let manifest = session
        .push_manifest(&image.manifest, &image.media_type)
        .await?;
    Ok(Json(PushReceipt {
        reference: request.reference,
        manifest,
    }))
}

pub(crate) async fn share_image(
    state: ApiState,
    Json(request): Json<ShareRequest>,
) -> Result<Json<ImageInspection>> {
    let name = request
        .name
        .ok_or_else(|| Error::invalid("an image share names the image"))?;
    let caller = state.caller()?.clone();
    state
        .call(control::Share {
            caller,
            name,
            share: request.share,
        })
        .await
        .map(Json)
}

pub(crate) async fn pull_image(
    state: ApiState,
    Json(mut request): Json<PullRequest>,
) -> Result<Json<PullOperation>> {
    // Registry logins belong to a project; a client never names another one.
    request.project = Some(state.caller()?.acting().unwrap_or(ProjectId::DEFAULT));
    state.call(control::Pull { request }).await.map(Json)
}

pub(crate) async fn pull_status(
    state: ApiState,
    Path(id): Path<RequestId>,
) -> Result<Json<PullOperation>> {
    state
        .call(control::PullStatus { request_id: id })
        .await
        .map(Json)
}

pub(crate) async fn import_image(
    state: ApiState,
    headers: HeaderMap,
    Json(request): Json<ImportRequest>,
) -> Result<Json<Preparation>> {
    let transfer = state.transfer(&headers)?.ok_or_else(|| {
        Error::invalid("importing an image needs the transfer that uploaded its archive")
    })?;
    state
        .call(control::Import { request, transfer })
        .await
        .map(Json)
}

pub(crate) async fn prune(
    state: ApiState,
    Json(request): Json<PruneRequest>,
) -> Result<Json<PruneOperation>> {
    state.call(control::Prune { request }).await.map(Json)
}

pub(crate) async fn prune_status(
    state: ApiState,
    Path(id): Path<RequestId>,
) -> Result<Json<PruneOperation>> {
    state
        .call(control::PruneStatus { request_id: id })
        .await
        .map(Json)
}

pub(crate) async fn image_list(state: ApiState) -> Result<Json<Vec<CatalogEntry>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn image_inspect(
    state: ApiState,
    Path(name): Path<String>,
) -> Result<Json<ImageInspection>> {
    state.call(control::Get { name }).await.map(Json)
}

pub(crate) async fn preparation(
    state: ApiState,
    Path(id): Path<PreparationId>,
) -> Result<Json<Preparation>> {
    state.call(control::GetPreparation { id }).await.map(Json)
}

#[derive(Serialize)]
pub(crate) struct ImportReceipt {
    image: ContentDigest,

    transfer: TransferId,
}

pub(crate) async fn import(
    state: ApiState,
    Path(target): Path<ContentDigest>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ImportReceipt>> {
    let transfer = state.transfer(&headers)?.ok_or_else(|| {
        Error::invalid("publishing a prepared image needs the transfer that uploaded it")
    })?;
    let response_id = target.clone();
    let root = Arc::clone(&state.root);
    let cache = state.cache.clone();
    let permit = Arc::clone(&state.uploads)
        .try_acquire_owned()
        .map_err(|_| Error::busy("cache transfer concurrency limit reached"))?;
    tokio::task::spawn_blocking(move || -> Result<()> {
        let _permit = permit;
        let (objects, manifest) = image::manifest_requirements(&target, &body)?;
        if !cache.transfer_holds(transfer, &objects)? {
            return Err(Error::not_found(
                "upload the image's artifacts in this transfer before publishing it",
            ));
        }

        let writer = cache.reserve(transfer, objects, Some(manifest), WriterKind::Transfer)?;
        image::import_manifest(&root, &target, &body, &writer)?;
        writer.finish()?;
        Ok(())
    })
    .await??;
    state
        .call(control::RecordPrepared {
            image: response_id.clone(),
        })
        .await?;
    Ok(Json(ImportReceipt {
        image: response_id,
        transfer,
    }))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::IMAGE_IMPORTS, post(import_image))
        .route(route::IMAGE_ARCHIVE, get(export_archive))
        .route(route::IMAGE_PUSHES, post(push_image))
        .route(route::IMAGE_CATALOG, get(image_list))
        .route(route::IMAGE, get(image_inspect))
        .route(route::IMAGE_SHARES, post(share_image))
        .route(route::IMAGE_PULLS, post(pull_image))
        .route(route::IMAGE_PULL, get(pull_status))
        .route(route::IMAGE_PREPARATION, get(preparation))
        .route(route::CACHE_PRUNES, post(prune))
        .route(route::CACHE_PRUNE, get(prune_status))
        .route(route::ARTIFACT, put(upload))
        .route(route::PREPARED_IMAGE, post(import))
}
