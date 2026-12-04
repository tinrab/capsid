use std::path::Path;

use capsid_host::StateLayout;
use capsid_model::{TransferId, image::ObjectSpec};
use capsid_protocol::ContentDigest;
use capsid_runtime::Artifact;

use crate::{ArtifactCache, WriterKind, image};

pub type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

// A prepared VM image manifest whose kernel, runtime, and application are one
// artifact at `path`, which need not exist.
pub fn manifest(
    path: &str,
    digest: &ContentDigest,
    size_bytes: u64,
    argv: &str,
) -> serde_json::Result<Vec<u8>> {
    let artifact = || Artifact {
        path: path.into(),
        digest: digest.clone(),
        size_bytes,
    };
    image::encode_manifest(
        [artifact(), artifact(), artifact()],
        vec![argv.to_owned()],
        Default::default(),
        Default::default(),
    )
}

// Creates the image and artifact directories, then configures the cache in them.
pub fn configure(root: &Path, limit_bytes: Option<u64>) -> Result<ArtifactCache> {
    for directory in [root.artifacts(), root.images()] {
        capsid_host::private_directory(&directory)?;
    }
    Ok(ArtifactCache::create(root, limit_bytes)?)
}

// Publishes a prepared image whose one artifact holds `content` and releases
// the transfer, as a finished import leaves it.
pub fn publish_image(
    root: &Path,
    cache: &ArtifactCache,
    content: &[u8],
    argv: &str,
) -> Result<(ContentDigest, ObjectSpec)> {
    let object = ObjectSpec {
        digest: ContentDigest::of(content),
        bytes: content.len() as u64,
    };
    let bytes = manifest(object.digest.hex(), &object.digest, object.bytes, argv)?;
    let id = ContentDigest::of(&bytes);
    let (objects, metadata) = image::manifest_requirements(&id, &bytes)?;
    let writer = cache.reserve(
        TransferId::new(),
        objects,
        Some(metadata),
        WriterKind::Transfer,
    )?;
    writer.write(&object, content)?;
    image::import_manifest(root, &id, &bytes, &writer)?;
    let receipt = writer.finish()?;
    cache.lock()?.consume(receipt.transfer)?;
    Ok((id, object))
}
