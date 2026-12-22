use std::{
    fs::File,
    io::{BufWriter, Write},
    path::Path,
    sync::Arc,
};

use axum::{Json, routing::post};
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    access::ObjectKind,
    api::{NixLayerRequest, NixPath, route},
    image::{ImportRequest, Preparation},
};
use capsid_nix::{STORE, StorePath, TarSink, decompress, read_nar, write_store_directories};
use capsid_protocol::{ContentDigest, HashingReader, copy::MAX_LAYER_BYTES};
use tar::Builder;
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection},
    control::images::Archive,
    datasets, layers, scratch,
};

const MAX_PATHS: usize = 16 * 1024;

// Unpacks the store paths of a closure from the compressed NARs of a dataset
// version into one layer over the base image, and imports the result, as a
// commit does. The NARs are read as bytes and written as tar entries; nothing
// of them is written to this host's file system as a tree.
async fn add_layer(
    state: ApiState,
    Json(request): Json<NixLayerRequest>,
) -> Result<Json<Preparation>> {
    let NixLayerRequest {
        request_id,
        base,
        name,
        runtime,
        dataset: selector,
        manifest,
        paths,
    } = request;
    if paths.is_empty() || paths.len() > MAX_PATHS {
        return Err(Error::invalid(format!(
            "a layer holds 1 to {MAX_PATHS} store paths"
        )));
    }

    let permit = state.session(&state.uploads, "nix layer")?;
    let key = datasets::version(&state, selector.to_string(), manifest).await?;
    let base = state.call(Archive { name: base }).await?;
    let scratch = scratch::create(&state.root, "nix-layer")?;
    let root = Arc::clone(&state.root);
    let directory = scratch.path().to_owned();
    let object = task::spawn_blocking(move || {
        let (digest, bytes) = write_layer(&root, &key, &paths, &layers::layer_path(&directory))?;
        let extended = layers::Base {
            archive: &base.archive.digest,
            reference: base.reference.as_deref(),
            manifest: &base.manifest,
        };
        layers::compose(&root, &directory, &extended, &digest, bytes, None)
    })
    .await??;

    let request = ImportRequest {
        request_id,
        archive: object.digest.clone(),
        name,
        reference: None,
        manifest: None,
        runtime,
    };
    layers::import(&state, scratch.path(), object, permit, request).await
}

// Writes every path, sorted, under the store, checking each archive's digest
// and each NAR's hash and size against the request.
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
    write_store_directories(&mut builder)?;
    let store = STORE.trim_start_matches('/');
    for path in sorted {
        let store_path = StorePath::parse(&path.path)?;
        let file = dataset::open(root, key, &path.file)?;
        let mut nar = HashingReader::new(decompress(&path.compression, file)?);
        let prefix = format!("{store}/{}", store_path.base_name());
        read_nar(&mut nar, &mut TarSink::new(&mut builder, &prefix)).map_err(|error| {
            Error::invalid(format!("the archive of {} can't be read", path.path)).with_source(error)
        })?;
        if nar.digest() != path.nar_hash || nar.length() != path.nar_size {
            return Err(Error::invalid(format!(
                "{} differs from its NarHash or NarSize",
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

pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::NIX_LAYERS,
        collection(ObjectKind::Image).on_leader(),
        post(add_layer),
    )
}
