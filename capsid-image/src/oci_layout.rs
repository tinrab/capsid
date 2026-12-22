use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_core::len_u64;
use capsid_oci_spec::{
    DescriptorSize, Error as SpecError,
    image::{Descriptor, ImageIndex, MediaType, OciLayout},
    json,
};
use capsid_protocol::ContentDigest;

use crate::Result;

pub(crate) const LAYOUT_FILE: &str = "oci-layout";

pub(crate) const INDEX_FILE: &str = "index.json";

pub const BLOBS_DIR: &str = "blobs/sha256";

pub fn blob_path(root: &Path, digest: &ContentDigest) -> PathBuf {
    root.join(BLOBS_DIR).join(digest.hex())
}

pub fn descriptor(media: MediaType, digest: &ContentDigest, bytes: u64) -> Result<Descriptor> {
    Ok(Descriptor::new(
        media,
        digest.to_string().parse().map_err(SpecError::from)?,
        DescriptorSize::try_from(bytes).map_err(SpecError::from)?,
    ))
}

// Adds a blob to the layout at `root`.
pub(crate) fn write_blob(root: &Path, media: MediaType, bytes: &[u8]) -> Result<Descriptor> {
    let digest = ContentDigest::of(bytes);
    fs::write(blob_path(root, &digest), bytes)?;
    descriptor(media, &digest, len_u64(bytes.len()))
}

// Gives a layer that a Docker manifest names the media type of the same bytes
// in an OCI one.
pub(crate) fn adapt_layer(layer: &mut Descriptor) {
    if layer.media_type == MediaType::DockerLayerGzip {
        layer.media_type = MediaType::ImageLayerGzip;
    }
}

// The two documents beside `BLOBS_DIR` that make a directory an OCI layout
// naming one manifest, as file names and contents.
pub fn layout_files(manifest: Descriptor) -> Result<[(&'static str, Vec<u8>); 2]> {
    Ok([
        (LAYOUT_FILE, json::to_vec(&OciLayout::new())?),
        (INDEX_FILE, json::to_vec(&ImageIndex::new(vec![manifest]))?),
    ])
}
