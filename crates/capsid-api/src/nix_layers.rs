use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    sync::Arc,
};

use axum::{Json, routing::post};
use capsid_artifact::ImageBlobs;
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::Addition;
use capsid_model::{
    access::ObjectKind,
    api::{NixLayerRequest, NixPath, route},
    image::{
        ObjectSpec,
        version::{Origin, Tagged},
    },
};
use capsid_nix::{STORE, StorePath, TarSink, decompress, read_nar, write_store_directories};
use capsid_preparation::Staging;
use capsid_protocol::{ContentDigest, HashingReader, copy::MAX_LAYER_BYTES};
use tar::Builder;
use tokio::task;
use tokio_util::sync::CancellationToken;

use crate::{
    ApiState,
    access::{Routes, collection},
    control::images::{Add, Get, Made},
    datasets, layers,
};

const MAX_PATHS: usize = 16_384;

// What the history of an image says about the layer.
const CREATED_BY: &str = "capsid dev build";

// The layer until its digest is known.
const LAYER_FILE: &str = "layer.tar";

// Unpacks the store paths of a closure from the compressed NARs of a dataset
// version into one layer, and puts it on top of the base image. The NARs are
// read as bytes and written as tar entries; nothing of them is written to this
// host's file system as a tree.
async fn add_layer(state: ApiState, Json(request): Json<NixLayerRequest>) -> Result<Json<Tagged>> {
    let NixLayerRequest {
        request_id,
        base,
        name,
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
    let made = Made {
        request_id,
        name: name.clone(),
    };
    if let Some(made) = state.call(made).await? {
        return Ok(Json(made));
    }

    let key = datasets::version(&state, selector.to_string(), manifest).await?;
    let origin = Origin::Packages { base: base.clone() };
    let base = state.call(Get { image: base }).await?.image;
    let staging = Staging::create(&state.root, CancellationToken::new())?;
    let root = Arc::clone(&state.root);
    let image = task::spawn_blocking(move || {
        let layer = write_layer(&root, &key, &paths, &staging)?;
        let addition = Addition {
            layer: &layer,
            created_by: CREATED_BY,
            process: None,
        };
        layers::compose(&root, &staging, &base, &addition)
    })
    .await??;
    drop(permit);
    state
        .reply(Add {
            request_id,
            name,
            image,
            origin,
        })
        .await
}

// Writes every path, sorted, under the store, checking each archive's digest
// and each NAR's hash and size against the request.
fn write_layer(
    root: &StateRoot,
    key: &dataset::Key,
    paths: &[NixPath],
    staging: &Staging,
) -> Result<ObjectSpec> {
    let mut sorted: Vec<&NixPath> = paths.iter().collect();
    sorted.sort_by(|left, right| left.path.cmp(&right.path));
    sorted.dedup_by(|left, right| left.path == right.path);
    let expanded = sorted
        .iter()
        .fold(0u64, |sum, path| sum.saturating_add(path.nar_size));
    ImageBlobs::of(root).ensure_room(expanded)?;
    let blobs = staging.blobs()?;
    let output = blobs.directory().join(LAYER_FILE);
    let mut builder = Builder::new(BufWriter::new(File::create(&output)?));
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
    let bytes = file.metadata()?.len();
    if bytes > MAX_LAYER_BYTES {
        return Err(Error::invalid(
            "the closure's layer exceeds the largest layer",
        ));
    }

    let digest = ContentDigest::read(File::open(&output)?)?;
    fs::rename(output, blobs.path(&digest))?;
    Ok(ObjectSpec { digest, bytes })
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::NIX_LAYERS,
        collection(ObjectKind::Image).on_leader(),
        post(add_layer),
    )
}
