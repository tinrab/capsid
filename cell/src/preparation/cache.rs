use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{self, Read},
    path::{Path, PathBuf},
};

use cell_image::{
    ContentDigest,
    builder::{BLOCK_SIZE, BUILDER_PROTOCOL_VERSION, MAX_OUTPUT_MIB, MIN_OUTPUT_MIB, PREPARER},
};
use serde::{Deserialize, Serialize};

use super::PreparedRecord;
use crate::{host, image::PreparedImage, supervisor};

/// Canonical identity of a preparation recipe applied to one OCI manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ConversionKey(ContentDigest);

impl ConversionKey {
    pub(crate) fn new(manifest: &ContentDigest, assets: &str) -> io::Result<Self> {
        let recipe = serde_json::json!({
            "manifest":manifest,"assets":assets,"platform":"linux/amd64",
            "preparer":PREPARER,"builder_protocol":BUILDER_PROTOCOL_VERSION,
            "guest_protocol":cell_protocol::VERSION,"prepared_schema":2,
            "block_size":BLOCK_SIZE,"min_output_mib":MIN_OUTPUT_MIB,"max_output_mib":MAX_OUTPUT_MIB
        });
        Ok(Self(ContentDigest::read(
            serde_json::to_vec(&recipe)
                .map_err(io::Error::other)?
                .as_slice(),
        )?))
    }

    /// Validated content ID suitable for a cache directory name.
    pub fn hex(&self) -> &str {
        self.0.hex()
    }
}

/// Only the lock owner may materialize or publish this canonical conversion.
/// The guard also protects a verified cache hit until its operation is durable.
pub(crate) struct Conversion {
    directory: PathBuf,
    _lock: File,
}

impl Conversion {
    pub fn claim(root: &Path, key: &ConversionKey) -> io::Result<Self> {
        let directory = root.join("conversions").join(key.hex());
        supervisor::private_directory(&directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("owner.lock"))?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "conversion is owned by another operation",
            ),
            TryLockError::Error(error) => error,
        })?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    pub fn load(&self, root: &Path, key: &ConversionKey) -> io::Result<Option<PreparedRecord>> {
        let record: PreparedRecord = match host::read_json(&self.directory.join("ready.json")) {
            Ok(record) => record,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if record.conversion.as_ref() != Some(key)
            || &ConversionKey::new(&record.manifest, &record.assets)? != key
            || !crate::image::valid_content_id(&record.id)
        {
            return Err(io::Error::other("cached conversion identity is corrupt"));
        }
        let manifest = root.join("images").join(&record.id).join("prepared.json");
        if ContentDigest::read(File::open(&manifest)?.take(64 * 1024 + 1))?.hex() != record.id {
            return Err(io::Error::other(
                "cached prepared manifest checksum mismatch",
            ));
        }
        PreparedImage::load(&manifest).map_err(io::Error::other)?;
        Ok(Some(record))
    }

    pub fn publish(&self, record: &PreparedRecord) -> io::Result<()> {
        host::atomic_json(&self.directory.join("ready.json"), record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversion_identity_pins_manifest_assets_and_materialization_recipe() -> io::Result<()> {
        let a = ContentDigest::read(b"manifest-a".as_slice())?;
        let b = ContentDigest::read(b"manifest-b".as_slice())?;
        assert_eq!(
            ConversionKey::new(&a, "assets-a")?,
            ConversionKey::new(&a, "assets-a")?
        );
        assert_ne!(
            ConversionKey::new(&a, "assets-a")?,
            ConversionKey::new(&b, "assets-a")?
        );
        assert_ne!(
            ConversionKey::new(&a, "assets-a")?,
            ConversionKey::new(&a, "assets-b")?
        );
        Ok(())
    }

    #[test]
    fn conversion_ownership_is_exclusive_and_released_with_the_guard() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let key = ConversionKey::new(&ContentDigest::read(b"manifest".as_slice())?, "assets")?;
        let first = Conversion::claim(root.path(), &key)?;
        assert!(Conversion::claim(root.path(), &key).is_err());
        drop(first);
        Conversion::claim(root.path(), &key)?;
        Ok(())
    }

    #[test]
    fn cached_prepared_manifest_bytes_must_match_their_content_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt};
        let root = tempfile::tempdir()?;
        for name in ["artifacts", "images"] {
            supervisor::private_directory(&root.path().join(name))?;
        }
        let disk = ContentDigest::read(b"test artifact".as_slice())?;
        fs::write(
            root.path().join("artifacts").join(disk.hex()),
            b"test artifact",
        )?;
        let artifact = serde_json::json!({"path":disk.hex(),"sha256":disk.hex(),"size_bytes":13});
        let bytes = serde_json::to_vec(
            &serde_json::json!({"schema_version":2,"guest_protocol_version":cell_protocol::VERSION,"architecture":"x86_64","firecracker_version":"1.17.0","kernel":artifact,"runtime":artifact,"application":artifact,"argv":["/echo"],"env":{},"process":cell_protocol::ProcessSettings::default()}),
        )?;
        let id = crate::image::content_id(&bytes);
        let cache = crate::storage::ArtifactCache::configure(root.path(), None)?;
        let (objects, metadata) = crate::image::manifest_requirements(&id, &bytes)?;
        let publication = cache.reserve(
            crate::domain::TransferId::new(),
            objects,
            Some(metadata),
            crate::storage::WriterKind::Transfer,
        )?;
        crate::image::import_manifest(root.path(), &id, &bytes, &publication)?;
        publication.finish()?;
        let manifest = ContentDigest::read(b"source manifest".as_slice())?;
        let key = ConversionKey::new(&manifest, "assets")?;
        let conversion = Conversion::claim(root.path(), &key)?;
        conversion.publish(&PreparedRecord {
            id: id.clone(),
            manifest,
            assets: "assets".to_owned(),
            conversion: Some(key.clone()),
            defaults: cell_image::ImageDefaults {
                entrypoint: vec!["/echo".to_owned()],
                command: Vec::new(),
                environment: BTreeMap::new(),
                working_directory: "/".to_owned(),
                user: "0".to_owned(),
                stop_signal: "SIGTERM".to_owned(),
            },
        })?;
        assert!(conversion.load(root.path(), &key)?.is_some());
        let path = root.path().join("images").join(id).join("prepared.json");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let mut changed = bytes;
        changed.push(b'\n');
        fs::write(path, changed)?;
        assert!(conversion.load(root.path(), &key).is_err());
        Ok(())
    }
}
