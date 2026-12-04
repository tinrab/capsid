use std::path::{Path, PathBuf};

use capsid_artifact::image::{self, PreparedImage};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateLayout};
use capsid_protocol::{
    ContentDigest,
    builder::{BLOCK_SIZE, MAX_OUTPUT_MIB, MIN_OUTPUT_MIB, PREPARER, VERSION as BUILDER_VERSION},
};
use serde::{Deserialize, Serialize};

use crate::PreparedRecord;

// Held by the builder or prune that owns a conversion. Never unlinked, so that
// a waiting builder keeps locking the same inode.
pub(crate) const OWNER_LOCK: &str = "owner.lock";

// The prepared image a finished conversion produced.
pub(crate) const READY_RECORD: &str = "ready.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ConversionKey(ContentDigest);

impl ConversionKey {
    pub fn create(manifest: &ContentDigest, assets: &str) -> Result<Self> {
        let recipe = serde_json::json!({
            "manifest":manifest,"assets":assets,"platform":"linux/amd64",
            "preparer":PREPARER,"builder_protocol":BUILDER_VERSION,
            "guest_protocol":capsid_protocol::VERSION,"prepared_schema":3,
            "block_size":BLOCK_SIZE,"min_output_mib":MIN_OUTPUT_MIB,"max_output_mib":MAX_OUTPUT_MIB
        });
        Ok(Self(ContentDigest::read(
            serde_json::to_vec(&recipe)?.as_slice(),
        )?))
    }

    pub fn hex(&self) -> &str {
        self.0.hex()
    }
}

pub(crate) struct Conversion {
    directory: PathBuf,
    _lock: FileLock,
}

impl Conversion {
    pub(crate) fn claim(root: &Path, key: &ConversionKey) -> Result<Self> {
        let directory = root.conversion(key.hex());
        capsid_host::private_directory(&directory)?;
        let lock = capsid_host::try_lock_file(&directory.join(OWNER_LOCK))?
            .ok_or_else(|| Error::busy("conversion is owned by another operation"))?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    pub(crate) fn load(&self, root: &Path, key: &ConversionKey) -> Result<Option<PreparedRecord>> {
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
