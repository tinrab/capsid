use std::{
    fs::File,
    path::{Path, PathBuf},
};

use capsid_artifact::image::{self, PreparedImage};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_protocol::{
    ContentDigest,
    builder::{BLOCK_SIZE, MAX_OUTPUT_MIB, MIN_OUTPUT_MIB, PREPARER, VERSION as BUILDER_VERSION},
};
use serde::{Deserialize, Serialize};

use super::PreparedRecord;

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
    _lock: File,
}

impl Conversion {
    pub(crate) fn claim(root: &Path, key: &ConversionKey) -> Result<Self> {
        let directory = root.conversion(key.hex());
        capsid_host::private_directory(&directory)?;
        let lock = capsid_host::try_lock_file(&directory.join("owner.lock"))?
            .ok_or_else(|| Error::busy("conversion is owned by another operation"))?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    pub(crate) fn load(&self, root: &Path, key: &ConversionKey) -> Result<Option<PreparedRecord>> {
        let Some(record): Option<PreparedRecord> =
            capsid_host::read_json_optional(&self.directory.join("ready.json"))?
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
            &self.directory.join("ready.json"),
            record,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_conversion_identity_pins_manifest_assets_and_materialization_recipe() -> Result {
        let a = ContentDigest::read(b"manifest-a".as_slice())?;
        let b = ContentDigest::read(b"manifest-b".as_slice())?;
        assert_eq!(
            ConversionKey::create(&a, "assets-a")?,
            ConversionKey::create(&a, "assets-a")?
        );
        assert_ne!(
            ConversionKey::create(&a, "assets-a")?,
            ConversionKey::create(&b, "assets-a")?
        );
        assert_ne!(
            ConversionKey::create(&a, "assets-a")?,
            ConversionKey::create(&a, "assets-b")?
        );
        Ok(())
    }

    #[test]
    fn test_conversion_ownership_is_exclusive_and_released_with_the_guard() -> Result {
        let root = tempfile::tempdir()?;
        let key = ConversionKey::create(&ContentDigest::read(b"manifest".as_slice())?, "assets")?;
        let first = Conversion::claim(root.path(), &key)?;
        assert!(Conversion::claim(root.path(), &key).is_err());
        drop(first);
        Conversion::claim(root.path(), &key)?;
        Ok(())
    }

    #[test]
    fn test_cached_prepared_manifest_bytes_must_match_their_content_identity() -> Result {
        use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt};
        let root = tempfile::tempdir()?;
        for name in ["artifacts", "images"] {
            capsid_host::private_directory(&root.path().join(name))?;
        }
        let disk = ContentDigest::read(b"test artifact".as_slice())?;
        fs::write(root.path().artifact(&disk), b"test artifact")?;
        let bytes = image::test_manifest(disk.hex(), &disk, 13, "/echo");
        let id = ContentDigest::of(&bytes);
        let cache = capsid_artifact::ArtifactCache::configure(root.path(), None)?;
        let (objects, metadata) = image::manifest_requirements(&id, &bytes)?;
        let publication = cache.reserve(
            capsid_model::TransferId::new(),
            objects,
            Some(metadata),
            capsid_artifact::WriterKind::Transfer,
        )?;
        image::import_manifest(root.path(), &id, &bytes, &publication)?;
        publication.finish()?;
        let manifest = ContentDigest::read(b"source manifest".as_slice())?;
        let key = ConversionKey::create(&manifest, "assets")?;
        let conversion = Conversion::claim(root.path(), &key)?;
        conversion.publish(&PreparedRecord {
            id: id.clone(),
            manifest,
            assets: "assets".to_owned(),
            conversion: Some(key.clone()),
            defaults: capsid_protocol::image::ImageDefaults {
                entrypoint: vec!["/echo".to_owned()],
                command: Vec::new(),
                environment: BTreeMap::new(),
                working_directory: "/".to_owned(),
                user: "0".to_owned(),
                stop_signal: "SIGTERM".to_owned(),
            },
        })?;
        assert!(conversion.load(root.path(), &key)?.is_some());
        let path = root.path().image(&id).manifest();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let mut changed = bytes;
        changed.push(b'\n');
        fs::write(path, changed)?;
        assert!(conversion.load(root.path(), &key).is_err());
        Ok(())
    }
}
