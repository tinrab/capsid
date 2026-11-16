use std::{fs, path::PathBuf, sync::Arc, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::HeaderMap,
};
use cell_image::MAX_SOURCE_BYTES;
use futures_util::StreamExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{io::AsyncWriteExt, sync::oneshot};

use super::{Action, ApiState, ImageAction, InstanceAction};
use crate::{
    domain::{RequestId, TransferId},
    error::{Error, Result},
    fault, image,
    preparation::ImportRequest,
    pruning::PruneRequest,
    pull::PullRequest,
    storage::{ObjectSpec, WriterKind},
};

pub(crate) fn transfer(headers: &HeaderMap) -> Result<Option<TransferId>, Error> {
    headers
        .get("x-cell-transfer")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| Error::invalid("invalid transfer session ID"))
        })
        .transpose()
}

pub(crate) async fn upload(
    State(s): State<ApiState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>, Error> {
    tokio::time::timeout(
        Duration::from_secs(120),
        receive_artifact(s, id, headers, body),
    )
    .await
    .map_err(|_| Error::timed_out("artifact upload deadline expired"))?
}

pub(crate) enum ArtifactDestination {
    Cached,
    Staged {
        file: tokio::fs::File,
        temporary: PathBuf,
    },
}

pub(crate) async fn receive_artifact(
    s: ApiState,
    id: String,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>, Error> {
    if !image::valid_content_id(&id) {
        return Err(Error::invalid("invalid artifact content ID"));
    }

    let length: u64 = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| Error::invalid("artifact uploads require Content-Length"))?;
    if length == 0 || length > MAX_SOURCE_BYTES {
        return Err(Error::invalid("artifact must contain 1 byte to 4 GiB"));
    }

    let permit = Arc::clone(&s.uploads)
        .try_acquire_owned()
        .map_err(|_| Error::busy("artifact upload limit reached"))?;
    let transfer = transfer(&headers)?.unwrap_or_else(TransferId::new);
    let object = ObjectSpec {
        digest: format!("sha256:{id}").parse()?,
        bytes: length,
    };
    let cache = s.cache.clone();
    let reused_object = object.clone();
    let (cached, permit) = tokio::task::spawn_blocking(move || -> Result<_> {
        let cached = cache.reuse(transfer, &reused_object)?;
        Ok((cached, permit))
    })
    .await??;
    let (writer, mut destination, permit) = if let Some(writer) = cached {
        (writer, ArtifactDestination::Cached, permit)
    } else {
        let (reply, allocation) = oneshot::channel();
        let _ = s
            .call(Action::Instance(InstanceAction::ReserveUpload {
                bytes: length,
                reply,
            }))
            .await?;
        let allocation = allocation
            .await
            .map_err(|_| Error::internal("upload admission ended before allocation"))?;
        let cache = s.cache.clone();
        let root = Arc::clone(&s.root);
        let reserved = object.clone();
        let artifact_id = id.clone();
        let (writer, file, permit) = tokio::task::spawn_blocking(move || -> Result<_> {
            // The promise follows this task even if its async caller cancels.
            let writer = cache.reserve(transfer, vec![reserved], None, WriterKind::Transfer)?;
            fault::point(&root, "upload_reserved", transfer)?;
            let temporary = writer.staging()?.join(format!("{artifact_id}.tmp"));
            let file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            allocation.preallocate(&file)?;
            Ok((writer, file, permit))
        })
        .await??;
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
        .map_err(|_| Error::timed_out("artifact upload stalled"))?
    {
        let chunk = chunk?;
        count += chunk.len() as u64;
        if count > length {
            return Err(Error::invalid("artifact exceeds declared length"));
        }

        hash.update(&chunk);
        if let ArtifactDestination::Staged { file, .. } = &mut destination {
            file.write_all(&chunk).await?;
        }
    }

    if count != length || format!("{:x}", hash.finalize()) != id {
        return Err(Error::invalid("artifact size or checksum mismatch"));
    }

    let temporary = match destination {
        ArtifactDestination::Cached => None,
        ArtifactDestination::Staged { file, temporary } => {
            file.sync_all().await?;
            drop(file);
            Some(temporary)
        }
    };
    let receipt = tokio::task::spawn_blocking(move || -> Result<_> {
        let _permit = permit;
        if let Some(temporary) = temporary {
            writer.publish(&object, &temporary)?;
        }
        writer.finish()
    })
    .await??;
    Ok(Json(
        serde_json::json!({"artifact":id,"transfer":receipt.transfer,"expires_ms":receipt.expires_ms}),
    ))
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
