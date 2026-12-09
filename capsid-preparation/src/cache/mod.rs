use std::path::PathBuf;

use capsid_artifact::image::{self, PreparedImage};
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot};
use capsid_model::image::{ConversionKey, PreparedRecord};
use capsid_protocol::ContentDigest;

// Held by the builder or prune that owns a conversion. Never unlinked, so that
// a waiting builder keeps locking the same inode.
pub(crate) const OWNER_LOCK: &str = "owner.lock";

// The prepared image a finished conversion produced.
pub(crate) const READY_RECORD: &str = "ready.json";

pub(crate) struct Conversion {
    directory: PathBuf,
    _lock: FileLock,
}

impl Conversion {
    pub(crate) fn claim(root: &StateRoot, key: &ConversionKey) -> Result<Self> {
        let directory = root.conversion(key);
        files::private_directory(&directory)?;
        let lock = capsid_host::try_lock_file(&directory.join(OWNER_LOCK))?
            .ok_or_else(|| Error::busy("conversion is owned by another operation"))?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    pub(crate) fn load(
        &self,
        root: &StateRoot,
        key: &ConversionKey,
    ) -> Result<Option<PreparedRecord>> {
        let Some(record): Option<PreparedRecord> =
            capsid_host::read_json_optional(&self.directory.join(READY_RECORD))?
        else {
            return Ok(None);
        };
        if record.conversion.as_ref() != Some(key)
            || &ConversionKey::create(&record.manifest, &record.assets)? != key
        {
            return Err(Error::internal("cached conversion identity is corrupt"));
        }

        let manifest = root.image(&record.id).manifest();
        if ContentDigest::of(&image::read_manifest(&manifest)?) != record.id {
            return Err(Error::internal(
                "cached prepared manifest checksum mismatch",
            ));
        }

        PreparedImage::load(&manifest)?;
        Ok(Some(record))
    }

    pub(crate) fn publish(&self, record: &PreparedRecord) -> Result<()> {
        Ok(capsid_host::atomic_json(
            &self.directory.join(READY_RECORD),
            record,
        )?)
    }
}

#[cfg(test)]
mod tests;
