//! HTTP handlers for images.

use super::{Action, ApiError, ApiState};
use crate::{
    domain::{RequestId, TransferId},
    fault, image,
    preparation::ImportRequest,
    pruning::PruneRequest,
    pull::PullRequest,
    storage::{ObjectSpec, WriterKind},
};
use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use cell_image::builder::MAX_SOURCE_BYTES;
use futures_util::StreamExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs, io, path::PathBuf, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, sync::oneshot};

pub(super) fn transfer(headers: &HeaderMap) -> Result<Option<TransferId>, ApiError> {
    headers
        .get("x-cell-transfer")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| {
                    ApiError(
                        StatusCode::BAD_REQUEST,
                        "invalid transfer session ID".to_owned(),
                    )
                })
        })
        .transpose()
}

pub(super) async fn upload(
    State(s): State<ApiState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>, ApiError> {
    tokio::time::timeout(
        Duration::from_secs(120),
        receive_artifact(s, id, headers, body),
    )
    .await
    .map_err(|_| {
        ApiError(
            StatusCode::REQUEST_TIMEOUT,
            "artifact upload deadline expired".to_owned(),
        )
    })?
}

pub(super) enum ArtifactDestination {
    Cached,
    Staged {
        file: tokio::fs::File,
        temporary: PathBuf,
    },
}

pub(super) async fn receive_artifact(
    s: ApiState,
    id: String,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>, ApiError> {
    if !image::valid_content_id(&id) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid artifact content ID".to_owned(),
        ));
    }
    let length: u64 = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| {
            ApiError(
                StatusCode::LENGTH_REQUIRED,
                "artifact uploads require Content-Length".to_owned(),
            )
        })?;
    if length == 0 || length > MAX_SOURCE_BYTES {
        return Err(ApiError(
            StatusCode::PAYLOAD_TOO_LARGE,
            "artifact must contain 1 byte to 4 GiB".to_owned(),
        ));
    }
    let permit = Arc::clone(&s.uploads).try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "artifact upload limit reached".to_owned(),
        )
    })?;
    let transfer = transfer(&headers)?.unwrap_or_default();
    let object = ObjectSpec {
        digest: format!("sha256:{id}").parse().map_err(io::Error::other)?,
        bytes: length,
    };
    let cache = s.cache.clone();
    let reused_object = object.clone();
    let (cached, permit) = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let cached = cache.reuse(transfer, &reused_object)?;
        Ok((cached, permit))
    })
    .await
    .map_err(io::Error::other)??;
    let (writer, mut destination, permit) = if let Some(writer) = cached {
        (writer, ArtifactDestination::Cached, permit)
    } else {
        let (reply, allocation) = oneshot::channel();
        let _ = s.call(Action::ReserveUpload(length, reply)).await?;
        let allocation = allocation
            .await
            .map_err(|_| io::Error::other("upload admission ended before allocation"))?;
        let cache = s.cache.clone();
        let root = Arc::clone(&s.root);
        let reserved = object.clone();
        let artifact_id = id.clone();
        let (writer, file, permit) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            // The promise follows this task even if its async caller cancels.
            let writer = cache.reserve(transfer, vec![reserved], None, WriterKind::Transfer)?;
            fault::checkpoint(&root, "upload_reserved", transfer)?;
            let temporary = writer.staging()?.join(format!("{artifact_id}.tmp"));
            let file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            allocation.preallocate(&file)?;
            Ok((writer, file, permit))
        })
        .await
        .map_err(io::Error::other)??;
        let temporary = writer
            .staging()?
            .join(format!("{}.tmp", object.digest.hex()));
        (
            writer,
            ArtifactDestination::Staged {
                file: tokio::fs::File::from_std(file),
                temporary,
            },
            permit,
        )
    };
    let mut stream = body.into_data_stream();
    let mut hash = Sha256::new();
    let mut count = 0u64;
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::REQUEST_TIMEOUT,
                "artifact upload stalled".to_owned(),
            )
        })?
    {
        let chunk = chunk.map_err(io::Error::other)?;
        count += chunk.len() as u64;
        if count > length {
            return Err(ApiError(
                StatusCode::PAYLOAD_TOO_LARGE,
                "artifact exceeds declared length".to_owned(),
            ));
        }
        hash.update(&chunk);
        if let ArtifactDestination::Staged { file, .. } = &mut destination {
            file.write_all(&chunk).await?;
        }
    }
    if count != length || format!("{:x}", hash.finalize()) != id {
        return Err(ApiError(
            StatusCode::UNPROCESSABLE_ENTITY,
            "artifact size or checksum mismatch".to_owned(),
        ));
    }
    let temporary = match destination {
        ArtifactDestination::Cached => None,
        ArtifactDestination::Staged { file, temporary } => {
            file.sync_all().await?;
            drop(file);
            Some(temporary)
        }
    };
    let receipt = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let _permit = permit;
        if let Some(temporary) = temporary {
            writer.publish(&object, &temporary)?;
        }
        writer.finish()
    })
    .await
    .map_err(io::Error::other)??;
    Ok(Json(
        serde_json::json!({"artifact":id,"transfer":receipt.transfer,"expires_ms":receipt.expires_ms}),
    ))
}

pub(super) async fn pull_image(
    State(state): State<ApiState>,
    Json(request): Json<PullRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Pull(request)).await
}

pub(super) async fn pull_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PullStatus(id)).await
}

pub(super) async fn import_image(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<ImportRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::ImportImage(request, transfer(&headers)?))
        .await
}

pub(super) async fn prune(
    State(state): State<ApiState>,
    Json(request): Json<PruneRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Prune(request)).await
}

pub(super) async fn prune_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PruneStatus(id)).await
}
