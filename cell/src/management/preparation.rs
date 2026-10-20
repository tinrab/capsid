//! Publish a management variant through the existing verified artifact store.

use crate::{
    domain::TransferId,
    image,
    storage::{ArtifactCache, ManifestSpec, WriterKind},
    supervisor::ManagementRuntime,
};
use std::{io, path::Path};

pub(crate) struct Prepared {
    pub image: Option<String>,
    pub temporary_bytes: u64,
    pin: Option<(ArtifactCache, TransferId)>,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        if let Some((cache, transfer)) = &self.pin {
            match cache.lock().and_then(|mut guard| guard.consume(*transfer)) {
                Ok(()) => {}
                Err(error) => eprintln!("management artifact pin remains until expiry: {error}"),
            }
        }
    }
}

pub(crate) fn prepare(
    root: &Path,
    original: &str,
    runtime: Option<ManagementRuntime>,
) -> io::Result<Prepared> {
    let Some(runtime) = runtime else {
        return Ok(Prepared {
            image: None,
            temporary_bytes: cell_files::MAX_BYTES,
            pin: None,
        });
    };
    let image =
        image::PreparedImage::load(&root.join("images").join(original).join("prepared.json"))
            .map_err(io::Error::other)?
            .with_management_runtime(&runtime);
    let manifest = image.transfer_manifest().map_err(io::Error::other)?;
    let id = image::content_id(&manifest);
    let objects = image::transfer_objects(&id, &manifest).map_err(io::Error::other)?;
    let transfer = TransferId::new();
    let cache = ArtifactCache::open(root);
    let writer = cache.reserve(
        transfer,
        objects.clone(),
        Some(ManifestSpec {
            digest: format!("sha256:{id}").parse().map_err(io::Error::other)?,
            bytes: manifest.len() as u64,
        }),
        WriterKind::Transfer,
    )?;
    for object in &objects {
        let existing = root.join("artifacts").join(object.digest.hex());
        if existing.is_file()
            && existing.metadata()?.len() == object.bytes
            && image::checksum(&existing).map_err(io::Error::other)? == object.digest.hex()
        {
            continue;
        }
        let source = [&image.kernel, &image.runtime, &image.application]
            .into_iter()
            .find(|artifact| artifact.sha256() == object.digest.hex())
            .ok_or_else(|| io::Error::other("management variant lost a declared artifact"))?;
        writer.publish(object, source.path())?;
    }
    image::import_manifest(root, &id, &manifest, &writer).map_err(io::Error::other)?;
    writer.finish()?;
    let temporary_bytes = cell_files::MAX_BYTES
        .checked_add(runtime.kernel.size_bytes)
        .and_then(|bytes| bytes.checked_add(runtime.runtime.size_bytes))
        .ok_or_else(|| io::Error::other("management staging reservation overflow"))?;
    Ok(Prepared {
        image: Some(id),
        temporary_bytes,
        pin: Some((cache, transfer)),
    })
}
