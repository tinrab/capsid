use std::path::Path;

use capsid_artifact::{
    ArtifactCache, ManifestSpec, WriterKind,
    image::{self, PreparedImage},
};
use capsid_core::{ErrorReport, diagnostic, len_u64};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::TransferId;
use capsid_protocol::ContentDigest;
use capsid_runtime::ManagementRuntime;

pub struct Prepared {
    pub image: Option<ContentDigest>,
    pub temporary_bytes: u64,
    pin: Option<(ArtifactCache, TransferId)>,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        if let Some((cache, transfer)) = &self.pin {
            match cache.lock().and_then(|mut guard| guard.consume(*transfer)) {
                Ok(()) => {}
                Err(error) => {
                    diagnostic::error!(
                        "management artifact pin remains until expiry: {}",
                        error.report()
                    )
                }
            }
        }
    }
}

pub fn prepare(
    root: &Path,
    original: &ContentDigest,
    runtime: Option<ManagementRuntime>,
) -> Result<Prepared> {
    let Some(runtime) = runtime else {
        return Ok(Prepared {
            image: None,
            temporary_bytes: capsid_protocol::copy::MAX_BYTES,
            pin: None,
        });
    };
    let image = PreparedImage::open(root, original)?.with_management_runtime(&runtime);
    let manifest = image.transfer_manifest()?;
    let id = ContentDigest::of(&manifest);
    let objects = image::transfer_objects(&id, &manifest)?;
    let transfer = TransferId::new();
    let cache = ArtifactCache::open(root);
    let writer = cache.reserve(
        transfer,
        objects.clone(),
        Some(ManifestSpec {
            digest: id.clone(),
            bytes: len_u64(manifest.len()),
        }),
        WriterKind::Transfer,
    )?;
    for object in &objects {
        let existing = root.artifact(&object.digest);
        if existing.is_file()
            && existing.metadata()?.len() == object.bytes
            && image::file_digest(&existing)? == object.digest
        {
            continue;
        }

        let source = [&image.kernel, &image.runtime, &image.application]
            .into_iter()
            .find(|artifact| artifact.digest == object.digest)
            .ok_or_else(|| Error::internal("management variant lost a declared artifact"))?;
        writer.publish(object, &source.path)?;
    }

    image::import_manifest(root, &id, &manifest, &writer)?;
    writer.finish()?;
    let temporary_bytes = capsid_protocol::copy::MAX_BYTES
        .checked_add(runtime.kernel.size_bytes)
        .and_then(|bytes| bytes.checked_add(runtime.runtime.size_bytes))
        .ok_or_else(|| Error::internal("management staging reservation overflow"))?;
    Ok(Prepared {
        image: Some(id),
        temporary_bytes,
        pin: Some((cache, transfer)),
    })
}
