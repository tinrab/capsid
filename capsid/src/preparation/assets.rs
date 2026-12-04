use std::{collections::BTreeMap, fs, path::Path};

use capsid_protocol::ContentDigest;
use capsid_vmm::Artifact;
use serde::{Deserialize, Serialize};

use capsid_error::{Error, Result};
use capsid_artifact::image;

const MAX_ASSET_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Assets {
    pub kernel: Artifact,
    pub builder: Artifact,
    pub runtime: Artifact,

    pub agent: Artifact,
}

#[derive(Deserialize)]
struct Manifest {
    schema_version: u32,
    guest_protocol_version: u32,
    builder_protocol_version: u32,
    #[serde(default)]
    preparer: Option<String>,
    architecture: String,
    firecracker_version: String,
    artifacts: BTreeMap<String, Artifact>,
}

impl Assets {
    pub(crate) fn load(path: &Path) -> Result<Self> {
        let path = fs::canonicalize(path)?;
        let root = path
            .parent()
            .ok_or_else(|| Error::internal("guest asset manifest has no directory"))?;
        let manifest: Manifest = capsid_host::read_json(&path)?;
        if manifest.guest_protocol_version != capsid_protocol::VERSION
            || manifest.schema_version != capsid_protocol::builder::BUNDLE_SCHEMA_VERSION
            || manifest.builder_protocol_version != capsid_protocol::builder::VERSION
            || manifest.preparer.as_deref() != Some(capsid_protocol::builder::PREPARER)
            || manifest.architecture != capsid_model::ARCHITECTURE
            || manifest.firecracker_version != image::FIRECRACKER_VERSION
        {
            return Err(Error::from(capsid_protocol::image::ImageFailure::new(
                capsid_protocol::image::FailureCategory::GuestIncompatible,
                "incompatible guest asset bundle; rebuild it with scripts/build_builder.py",
            )));
        }

        let asset = |name: &str| -> Result<Artifact> {
            let declared = manifest.artifacts.get(name).ok_or_else(|| {
                Error::internal(format!(
                    "guest asset bundle is missing {name}; rebuild it with scripts/build_builder.py"
                ))
            })?;
            if declared.size_bytes > MAX_ASSET_BYTES {
                return Err(Error::internal("guest asset exceeds 512 MiB"));
            }

            let asset = declared.resolve(root)?;
            asset.verify()?;
            Ok(asset)
        };
        Ok(Self {
            kernel: asset("vmlinux")?,
            builder: asset("builder.ext4")?,
            runtime: asset("runtime.ext4")?,
            agent: asset("capsid-agent")?,
        })
    }

    pub(crate) fn fingerprint(&self) -> String {
        ContentDigest::of(
            format!(
                "{}:{}:{}:builder-v1:guest-v{}",
                self.kernel.digest.hex(),
                self.builder.digest.hex(),
                self.runtime.digest.hex(),
                capsid_protocol::VERSION,
            )
            .as_bytes(),
        )
        .hex()
        .to_owned()
    }
}
