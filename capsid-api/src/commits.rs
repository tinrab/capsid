use std::{
    fs::{self, File},
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
    time::Duration,
};

use axum::{Json, Router, extract::Path as Target, routing::post};
use capsid_artifact::Upload;
use capsid_error::{Error, Result};
use capsid_host::{
    IgnoreNotFound, StateLayout, diagnostic,
    net::{read_frame, write_frame},
};
use capsid_image::{ImageLimits, MAX_SOURCE_BYTES, Process, pack_layout, unpack_transport};
use capsid_model::{
    RequestId, Runtime, TransferId,
    api::{CommitRequest, route},
    image::{ImportRequest, ObjectSpec, Preparation},
};
use capsid_protocol::{ContentDigest, Hasher, copy};
use capsid_runtime::CopyOpening;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::io::ReaderStream;

use crate::{
    ApiState,
    control::{
        commits::{Base, LayerSource, Source},
        images::Import,
    },
    images::stage,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

const LAYER_BUFFER_BYTES: usize = 256 * 1024;

const LAYER_FILE: &str = "layer.tar";

const LAYOUT_DIRECTORY: &str = "layout";

const ARCHIVE_FILE: &str = "archive.tar";

// Reads the sandbox's changes as a layer while its guest keeps it paused,
// adds the layer to the base image's source archive, and imports the result,
// which the builder then prepares like any other image.
pub(crate) async fn commit(
    state: ApiState,
    Target(target): Target<String>,
    Json(request): Json<CommitRequest>,
) -> Result<Json<Preparation>> {
    let permit = state.session(&state.uploads, "commit")?;
    let caller = state.caller()?.clone();
    let base = state.call(Source { caller, target }).await?;
    let scratch = Scratch::create(&state.root.imports(), request.request_id)?;
    let layer_path = scratch.path().join(LAYER_FILE);
    let (digest, bytes) = capsid_host::with_deadline(
        copy::LAYER_DEADLINE,
        "sandbox layer transfer",
        read_layer(&state, &base, request.request_id, &layer_path),
    )
    .await??;

    let root = state.root.clone();
    let directory = scratch.path().to_owned();
    let object = tokio::task::spawn_blocking(move || {
        compose(&root, &directory, &base, &digest, bytes)
    })
    .await??;

    let archive = object.digest.clone();
    let transfer = TransferId::new();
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
    let file = tokio::fs::File::open(scratch.path().join(ARCHIVE_FILE)).await?;
    upload.receive(ReaderStream::new(file), permit).await?;

    let request = ImportRequest {
        request_id: request.request_id,
        archive,
        name: request.name,
        reference: None,
        manifest: None,
        runtime: Runtime::Firecracker,
    };
    state
        .call(Import { request, transfer })
        .await
        .map(Json)
}

// A commit's working directory, removed when the commit ends however it ends.
struct Scratch(PathBuf);

impl Scratch {
    fn create(parent: &Path, request_id: RequestId) -> Result<Self> {
        let path = parent.join(format!("commit-{request_id}"));
        // A commit with this request ID that stopped with its daemon left it.
        if fs::symlink_metadata(&path).ignore_not_found()?.is_some() {
            fs::remove_dir_all(&path)?;
        }

        capsid_host::private_directory(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            diagnostic::warning!("commit scratch cleanup: {error}");
        }
    }
}

async fn read_layer(
    state: &ApiState,
    base: &Base,
    request_id: RequestId,
    path: &Path,
) -> Result<(ContentDigest, u64)> {
    match &base.layer {
        LayerSource::Local(endpoint) => {
            let opening = endpoint
                .channel
                .open_copy(base.attempt, request_id, copy::Action::Layer)
                .await?;
            match opening {
                CopyOpening::Ready(mut guest) => receive(&mut guest, request_id, path).await,
                CopyOpening::Answered(response) => Err(refused(response)),
            }
        }
        LayerSource::Remote(target) => {
            let mut channel = state
                .cluster
                .attachments
                .open(
                    target.clone(),
                    capsid_attachment::Operation::Copy {
                        request_id,
                        action: copy::Action::Layer,
                    },
                )
                .await?;
            let response: copy::Response = capsid_host::with_deadline(
                HANDSHAKE_TIMEOUT,
                "sandbox layer handshake",
                channel.read_frame(),
            )
            .await??;
            match response {
                copy::Response::Ready => receive(&mut channel, request_id, path).await,
                response => Err(refused(response)),
            }
        }
    }
}

fn refused(response: copy::Response) -> Error {
    match response {
        copy::Response::Rejected { message } | copy::Response::Uncertain { message } => {
            Error::conflict(message)
        }
        copy::Response::Ready | copy::Response::Complete { .. } => {
            Error::internal("the guest answered a layer request out of order")
        }
    }
}

// Writes the layer the guest measured to `path`, checks it against that
// measure, and acknowledges the guest's receipt, which resumes the sandbox.
async fn receive(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    request_id: RequestId,
    path: &Path,
) -> Result<(ContentDigest, u64)> {
    let (bytes, digest) = match read_frame::<copy::Layer>(stream).await? {
        copy::Layer::Measured { bytes, digest } => (bytes, digest),
        copy::Layer::Rejected { message } => return Err(Error::conflict(message)),
    };
    if bytes > copy::MAX_LAYER_BYTES {
        return Err(Error::invalid("the sandbox's layer exceeds the largest commit"));
    }

    let mut file = tokio::fs::File::create(path).await?;
    let mut hasher = Hasher::default();
    let mut buffer = vec![0; LAYER_BUFFER_BYTES];
    let mut remaining = bytes;
    while remaining > 0 {
        let wanted = buffer.len().min(usize::try_from(remaining).unwrap_or(usize::MAX));
        let count = stream.read(&mut buffer[..wanted]).await?;
        if count == 0 {
            return Err(Error::internal("the sandbox's layer ended early"));
        }

        hasher.update(&buffer[..count]);
        file.write_all(&buffer[..count]).await?;
        remaining -= count as u64;
    }
    file.sync_all().await?;
    if hasher.digest() != digest {
        return Err(Error::internal("the sandbox's layer differs from its measure"));
    }

    match read_frame::<copy::Response>(stream).await? {
        copy::Response::Complete { receipt }
            if receipt.request_id == request_id && receipt.identity == digest =>
        {
            write_frame(stream, &copy::Ack { request_id }).await?;
            stream.shutdown().await?;
            Ok((digest, bytes))
        }
        response => Err(refused(response)),
    }
}

// Unpacks the base archive beside the layer, extends it, and packs the
// result; returns the new archive's size and digest.
fn compose(
    root: &Path,
    directory: &Path,
    base: &Base,
    digest: &ContentDigest,
    bytes: u64,
) -> Result<ObjectSpec> {
    let layout = directory.join(LAYOUT_DIRECTORY);
    unpack_transport(
        File::open(root.artifact(&base.archive))?,
        &layout,
        &ImageLimits::default(),
    )?;
    capsid_image::extend(
        &layout,
        base.reference.as_deref(),
        &base.manifest,
        &capsid_image::Layer {
            path: &directory.join(LAYER_FILE),
            digest,
            bytes,
        },
        &Process {
            argv: &base.argv,
            working_directory: &base.process.working_directory,
            user: &base.process.user,
            stop_signal: base.process.stop_signal.to_string(),
        },
    )?;

    let mut archive = File::create(directory.join(ARCHIVE_FILE))?;
    pack_layout(&layout, &mut archive, MAX_SOURCE_BYTES)?;
    archive.sync_all()?;
    let bytes = archive.seek(SeekFrom::End(0))?;
    archive.rewind()?;
    Ok(ObjectSpec {
        digest: ContentDigest::read(&mut archive)?,
        bytes,
    })
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new().route(route::INSTANCE_COMMIT, post(commit))
}
