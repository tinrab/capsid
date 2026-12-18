use std::{
    fs::File,
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
};

use axum::Json;
use capsid_artifact::Upload;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_image::{ImageLimits, Layer, MAX_SOURCE_BYTES, Process, pack_layout, unpack_transport};
use capsid_model::{
    TransferId,
    image::{ImportRequest, ObjectSpec, Preparation},
};
use capsid_protocol::ContentDigest;
use tokio::{fs, task};
use tokio_util::io::ReaderStream;

use crate::{ApiState, control::images::Import, images::stage, sessions::Permit};

const LAYER_FILE: &str = "layer.tar";

const LAYOUT_DIRECTORY: &str = "layout";

const ARCHIVE_FILE: &str = "archive.tar";

// The image a new layer extends: its source archive and the manifest in it.
pub(crate) struct Base<'a> {
    pub(crate) archive: &'a ContentDigest,

    pub(crate) reference: Option<&'a str>,

    pub(crate) manifest: &'a ContentDigest,
}

// Where a request's working directory holds the new layer.
pub(crate) fn layer_path(directory: &Path) -> PathBuf {
    directory.join(LAYER_FILE)
}

// Unpacks the base archive beside the layer, extends it, and packs the
// result; returns the new archive's size and digest. The image runs `process`
// when one is given, and the base's otherwise.
pub(crate) fn compose(
    root: &StateRoot,
    directory: &Path,
    base: &Base<'_>,
    digest: &ContentDigest,
    bytes: u64,
    process: Option<&Process<'_>>,
) -> Result<ObjectSpec> {
    let layout = directory.join(LAYOUT_DIRECTORY);
    unpack_transport(
        File::open(root.artifact(base.archive))?,
        &layout,
        &ImageLimits::DIRECTORY,
    )?;
    capsid_image::extend(
        &layout,
        base.reference,
        base.manifest,
        &Layer {
            path: &layer_path(directory),
            digest,
            bytes,
        },
        process,
    )?;

    // Read back for its digest after packing.
    let mut archive = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(directory.join(ARCHIVE_FILE))?;
    pack_layout(&layout, &mut archive, MAX_SOURCE_BYTES)?;
    archive.sync_all()?;
    let bytes = archive.seek(SeekFrom::End(0))?;
    archive.rewind()?;
    Ok(ObjectSpec {
        digest: ContentDigest::read(&mut archive)?,
        bytes,
    })
}

// Uploads the archive that `compose` packed in `directory`, unless the cache
// holds it already, and imports it; `request` names it by `object`'s digest.
pub(crate) async fn import(
    state: &ApiState,
    directory: &Path,
    object: ObjectSpec,
    permit: Permit,
    request: ImportRequest,
) -> Result<Json<Preparation>> {
    let transfer = TransferId::new();
    let cache = state.cache.clone();
    let reused = object.clone();
    let (upload, permit) = task::spawn_blocking(move || {
        Upload::reuse(&cache, transfer, &reused).map(|upload| (upload, permit))
    })
    .await??;
    let (upload, permit) = match upload {
        Some(upload) => (upload, permit),
        None => stage(state, transfer, object, permit).await?,
    };
    let file = fs::File::open(directory.join(ARCHIVE_FILE)).await?;
    upload.receive(ReaderStream::new(file), permit).await?;
    state.reply(Import { request, transfer }).await
}
