use std::{
    collections::BTreeSet,
    fs::File,
    path::Path,
    time::{Duration, SystemTime},
};

use capsid_core::{IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::Blobs;
use capsid_model::image::{Image, ObjectSpec};
use capsid_protocol::ContentDigest;

use crate::{Pieces, ensure_room, read_piece};

// A blob is here before the record of its image, and stays this long without
// one.
const UNNAMED_GRACE: Duration = Duration::from_hours(1);

// The blobs of every image of the cluster, which each controller keeps.
#[derive(Debug, Clone)]
pub struct ImageBlobs {
    root: StateRoot,

    pieces: Pieces,
}

impl ImageBlobs {
    pub fn of(root: &StateRoot) -> Self {
        Self {
            root: root.clone(),
            pieces: Pieces::new(root.image_blobs()),
        }
    }

    pub fn pieces(&self) -> &Pieces {
        &self.pieces
    }

    pub fn ensure_room(&self, bytes: u64) -> Result<()> {
        ensure_room(&self.root, bytes)
    }

    // The same files, for what reads images.
    pub fn files(&self) -> Blobs {
        Blobs::new(self.root.image_blobs())
    }

    pub fn missing(&self, image: &Image) -> Vec<ObjectSpec> {
        let mut blobs = image.blobs();
        blobs.retain(|blob| !self.pieces.holds(&blob.digest));
        blobs
    }

    // A new leader may still copy an image from the one before.
    pub fn require(&self, image: &Image) -> Result<()> {
        if self.missing(image).is_empty() {
            return Ok(());
        }
        Err(Error::busy(
            "this controller is still copying the image; try again in a moment",
        ))
    }

    pub fn read(&self, digest: &ContentDigest, offset: u64, limit: usize) -> Result<Vec<u8>> {
        let file = File::open(self.pieces.path(digest)).ignore_not_found()?;
        // A new leader may still copy it from the one before.
        let file = file.ok_or_else(|| {
            Error::busy(format!(
                "this controller doesn't have the blob {digest} yet"
            ))
        })?;
        read_piece(file, offset, limit)
    }

    // Moves the blobs of a checked image from `staging` to the others. Those
    // that aren't there have to be here already.
    pub fn publish(&self, staging: &Path, image: &Image) -> Result<()> {
        files::private_directory(&self.root.image_blobs())?;
        let _lock = capsid_host::lock_file(&self.root.image_blobs_lock())?;
        for blob in image.blobs() {
            let digest = &blob.digest;
            if self.touch(digest)? {
                continue;
            }

            let staged = staging.join(digest.hex());
            if !staged.try_exists()? {
                return Err(Error::busy(format!(
                    "the layer {digest} was removed meanwhile; try again"
                )));
            }

            File::open(&staged)?.sync_all()?;
            self.pieces.publish(&staged, digest)?;
        }
        Ok(())
    }

    // Keeps a blob that no record names yet from the next sweep, if it's here.
    fn touch(&self, digest: &ContentDigest) -> Result<bool> {
        let Some(file) = File::open(self.pieces.path(digest)).ignore_not_found()? else {
            return Ok(false);
        };
        file.set_modified(SystemTime::now())?;
        Ok(true)
    }

    // Removes the blobs that no image names, and what is left of copies.
    pub fn sweep(&self, named: &BTreeSet<ContentDigest>) -> Result<()> {
        let _lock = capsid_host::lock_file(&self.root.image_blobs_lock())?;
        self.pieces.sweep(named, UNNAMED_GRACE)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_core::testing::Result;
    use capsid_model::testing;

    use super::*;

    #[test]
    fn test_a_sweep_keeps_what_an_image_names_and_what_is_new() -> Result {
        let directory = tempfile::tempdir()?;
        let root = StateRoot::new(directory.path());
        let blobs = ImageBlobs::of(&root);
        fs::create_dir(root.image_blobs())?;
        let image = testing::image('a', 'd');
        let old = SystemTime::now() - 2 * UNNAMED_GRACE;
        for blob in image.blobs() {
            File::create(blobs.pieces().path(&blob.digest))?.set_modified(old)?;
        }

        let [unnamed, new] = ["unnamed", "new"].map(|text| ContentDigest::of(text.as_bytes()));
        File::create(blobs.pieces().path(&unnamed))?.set_modified(old)?;
        File::create(blobs.pieces().path(&new))?;

        let named = image.blobs().into_iter().map(|blob| blob.digest).collect();
        blobs.sweep(&named)?;
        assert_eq!(blobs.missing(&image), []);
        assert!(!blobs.pieces().holds(&unnamed));
        assert!(blobs.pieces().holds(&new));
        Ok(())
    }
}
