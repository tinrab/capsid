use std::{
    fs::File,
    io::{self, BufWriter, Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};

use axum::{Json, routing::post};
use capsid_artifact::Upload;
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::{ImageLimits, Layer, MAX_SOURCE_BYTES, pack_layout, unpack_transport};
use capsid_model::{
    TransferId,
    access::ObjectKind,
    api::{NixLayerRequest, NixPath, route},
    dataset::Inspection,
    image::{ImportRequest, ObjectSpec, Preparation},
};
use capsid_nix::{StorePath, TarSink, decompress, read_nar};
use capsid_protocol::{ContentDigest, HashingReader, copy::MAX_LAYER_BYTES};
use tar::{Builder, EntryType, Header};
use tokio::{fs, task};
use tokio_util::io::ReaderStream;

use crate::{
    ApiState,
    access::{Routes, collection},
    control::{self, images::Import},
    images::stage,
    scratch,
};

const MAX_PATHS: usize = 16 * 1024;

const LAYER_FILE: &str = "layer.tar";

const LAYOUT_DIRECTORY: &str = "layout";

const ARCHIVE_FILE: &str = "archive.tar";

// Unpacks the store paths of a closure from the compressed NARs of a dataset
// version into one layer over the base image, and imports the result, as a
// commit does. The NARs are read as bytes and written as tar entries; nothing
// of them is written to this host's file system as a tree.
async fn add_layer(
    state: ApiState,
    Json(request): Json<NixLayerRequest>,
) -> Result<Json<Preparation>> {
    if request.paths.is_empty() || request.paths.len() > MAX_PATHS {
        return Err(Error::invalid(format!(
            "a layer holds 1 to {MAX_PATHS} store paths"
        )));
    }

    let permit = state.session(&state.uploads, "nix layer")?;
    let found: Inspection = state
        .call(control::datasets::Inspect {
            target: request.dataset.to_string(),
        })
        .await?;
    if !found
        .versions
        .iter()
        .any(|version| version.manifest == request.manifest)
    {
        return Err(Error::not_found("the dataset has no such version"));
    }

    let base = state
        .call(control::images::Archive {
            name: request.base.clone(),
        })
        .await?;
    let key = dataset::Key {
        project: found.dataset.project,
        manifest: request.manifest.clone(),
    };
    let scratch = scratch::create(&state.root, "nix-layer")?;
    let root = Arc::clone(&state.root);
    let directory = scratch.path().to_owned();
    let paths = request.paths.clone();
    let object = task::spawn_blocking(move || {
        let (digest, bytes) = write_layer(&root, &key, &paths, &directory.join(LAYER_FILE))?;
        compose(&root, &directory, &base, &digest, bytes)
    })
    .await??;

    let archive = object.digest.clone();
    let transfer = TransferId::new();
    let cache = state.cache.clone();
    let reused = object.clone();
    let (upload, permit) = task::spawn_blocking(move || {
        Upload::reuse(&cache, transfer, &reused).map(|upload| (upload, permit))
    })
    .await??;
    let (upload, permit) = match upload {
        Some(upload) => (upload, permit),
        None => stage(&state, transfer, object, permit).await?,
    };
    let file = fs::File::open(scratch.path().join(ARCHIVE_FILE)).await?;
    upload.receive(ReaderStream::new(file), permit).await?;

    let request = ImportRequest {
        request_id: request.request_id,
        archive,
        name: request.name,
        reference: None,
        manifest: None,
        runtime: request.runtime,
    };
    state.reply(Import { request, transfer }).await
}

// Writes every path, sorted, under `nix/store`, checking each archive's
// digest and each NAR's hash and size against the request.
fn write_layer(
    root: &StateRoot,
    key: &dataset::Key,
    paths: &[NixPath],
    output: &Path,
) -> Result<(ContentDigest, u64)> {
    let mut sorted: Vec<&NixPath> = paths.iter().collect();
    sorted.sort_by(|left, right| left.path.cmp(&right.path));
    sorted.dedup_by(|left, right| left.path == right.path);
    let mut builder = Builder::new(BufWriter::new(File::create(output)?));
    for directory in ["nix", "nix/store"] {
        let mut header = Header::new_gnu();
        header.set_entry_type(EntryType::Directory);
        header.set_mode(0o755);
        header.set_mtime(1);
        header.set_size(0);
        builder.append_data(&mut header, directory, io::empty())?;
    }

    for path in sorted {
        let store_path = StorePath::parse(&path.path)?;
        let file = dataset::open(root, key, &path.file)?;
        let mut compressed = HashingReader::new(file);
        let mut nar = HashingReader::new(decompress(&path.compression, &mut compressed)?);
        let prefix = format!("nix/store/{}", store_path.base_name());
        read_nar(&mut nar, &mut TarSink::new(&mut builder, &prefix)).map_err(|error| {
            Error::invalid(format!("{}: {error}", path.path)).with_source(error)
        })?;
        if (nar.digest(), nar.length()) != (path.nar_hash.clone(), path.nar_size) {
            return Err(Error::invalid(format!(
                "{} differs from its NarHash or NarSize",
                path.path
            )));
        }

        drop(nar);
        if compressed.digest() != path.file {
            return Err(Error::invalid(format!(
                "the archive of {} differs from its FileHash",
                path.path
            )));
        }
    }

    let mut writer = builder.into_inner()?;
    writer.flush()?;
    let file = writer
        .into_inner()
        .map_err(|error| Error::from(error.into_error()))?;
    file.sync_all()?;
    let bytes = file.metadata()?.len();
    if bytes > MAX_LAYER_BYTES {
        return Err(Error::invalid(
            "the closure's layer exceeds the largest layer",
        ));
    }
    Ok((ContentDigest::read(File::open(output)?)?, bytes))
}

// Adds the layer to the base's source archive and packs it, keeping the
// base's process and environment.
fn compose(
    root: &StateRoot,
    directory: &Path,
    base: &control::images::ArchiveSource,
    digest: &ContentDigest,
    bytes: u64,
) -> Result<ObjectSpec> {
    let layout = directory.join(LAYOUT_DIRECTORY);
    unpack_transport(
        File::open(root.artifact(&base.archive.digest))?,
        &layout,
        &ImageLimits::DIRECTORY,
    )?;
    capsid_image::extend(
        &layout,
        base.reference.as_deref(),
        &base.manifest,
        &Layer {
            path: &directory.join(LAYER_FILE),
            digest,
            bytes,
        },
        None,
    )?;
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

pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::NIX_LAYERS,
        collection(ObjectKind::Image).on_leader(),
        post(add_layer),
    )
}
