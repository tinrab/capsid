use std::path::{Path, PathBuf};

use capsid_oci_spec::{
    image::{Descriptor, ImageIndex, OciLayout},
    json,
};
use capsid_protocol::ContentDigest;

use crate::Result;

pub const LAYOUT_FILE: &str = "oci-layout";

pub const INDEX_FILE: &str = "index.json";

pub const BLOBS_DIR: &str = "blobs/sha256";

pub fn blob_path(root: &Path, digest: &ContentDigest) -> PathBuf {
    root.join(BLOBS_DIR).join(digest.hex())
}

// The two documents beside `BLOBS_DIR` that make a directory an OCI layout
// naming one manifest, as file names and contents.
pub fn layout_files(manifest: Descriptor) -> Result<[(&'static str, Vec<u8>); 2]> {
    Ok([
        (LAYOUT_FILE, json::to_vec(&OciLayout::new())?),
        (INDEX_FILE, json::to_vec(&ImageIndex::new(vec![manifest]))?),
    ])
}
