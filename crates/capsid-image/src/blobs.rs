use std::{
    fs::{self, File},
    io::Seek,
    path::{Path, PathBuf},
};

use capsid_core::len_u64;
use capsid_oci_spec::{
    image::{Descriptor, ImageManifest, MediaType},
    json,
};
use capsid_protocol::{ContentDigest, read_bounded};

use crate::{
    Error, MAX_DOCUMENT_BYTES, Result,
    layout::{BLOBS_DIR, descriptor},
    selection::{self, Documents},
};

// A directory of blobs, each named by the hexadecimal digits of its digest.
#[derive(Debug, Clone)]
pub struct Blobs(PathBuf);

impl Blobs {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self(directory.into())
    }

    pub fn of_layout(root: &Path) -> Self {
        Self(root.join(BLOBS_DIR))
    }

    pub fn directory(&self) -> &Path {
        &self.0
    }

    pub fn path(&self, digest: &ContentDigest) -> PathBuf {
        self.0.join(digest.hex())
    }

    // Opens a blob whose content was compared with its descriptor.
    pub(crate) fn open(&self, descriptor: &Descriptor, limit: u64) -> Result<File> {
        let digest = selection::check_descriptor(descriptor, limit)?;
        let mut file = File::open(self.path(&digest)).map_err(|error| {
            Error::invalid(format!("the image has no blob {digest}")).with_source(error)
        })?;
        if file.metadata()?.len() != descriptor.size.get()
            || ContentDigest::read(&mut file)? != digest
        {
            return Err(Error::invalid(format!(
                "the blob {digest} differs from its size or digest"
            )));
        }

        file.rewind()?;
        Ok(file)
    }

    // The manifest of an image, and a descriptor with the media type that it
    // names itself.
    pub fn manifest(&self, id: &ContentDigest) -> Result<(ImageManifest, Descriptor)> {
        let bytes = read_bounded(File::open(self.path(id))?, MAX_DOCUMENT_BYTES)?;
        if ContentDigest::of(&bytes) != *id {
            return Err(Error::invalid(format!(
                "the manifest {id} differs from its digest"
            )));
        }

        let manifest: ImageManifest = json::from_slice(&bytes)?;
        let media = manifest
            .media_type
            .clone()
            .unwrap_or(MediaType::ImageManifest);
        let descriptor = descriptor(media, id, len_u64(bytes.len()))?;
        selection::check_manifest(&manifest, &descriptor)?;
        Ok((manifest, descriptor))
    }

    pub(crate) fn write(&self, media: MediaType, bytes: &[u8]) -> Result<Descriptor> {
        let digest = ContentDigest::of(bytes);
        fs::write(self.path(&digest), bytes)?;
        descriptor(media, &digest, len_u64(bytes.len()))
    }
}

impl Documents for Blobs {
    type Error = Error;

    fn read(&self, descriptor: &Descriptor) -> Result<Vec<u8>> {
        let file = self.open(descriptor, MAX_DOCUMENT_BYTES)?;
        Ok(read_bounded(file, MAX_DOCUMENT_BYTES)?)
    }
}
