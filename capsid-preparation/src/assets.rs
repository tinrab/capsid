use std::{collections::BTreeMap, fs, path::Path};

use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_model::ARCHITECTURE;
use capsid_protocol::{
    ContentDigest, builder,
    image::{FailureCategory, ImageFailure},
};
use capsid_runtime::{
    Artifact, GuestAssets,
    firecracker::{self, Guest},
};
use serde::{Deserialize, Serialize};

const MAX_ASSET_BYTES: u64 = 512 * MIB;

const SCRIPT_HOST_ARCHIVE: &str = "capsid-isolate.oci.tar";

const BUILD_ARCHIVE: &str = "buildkit.oci.tar";

pub fn guest_assets(path: &Path) -> Result<GuestAssets> {
    let assets = Assets::load(path)?;
    Ok(GuestAssets {
        guest: Guest {
            kernel: assets.kernel.digest.clone(),
            runtime: assets.runtime.digest.clone(),
        },
        fingerprint: assets.fingerprint(),
        agent: assets.agent.path,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Assets {
    pub kernel: Artifact,
    pub builder: Artifact,
    pub runtime: Artifact,

    pub agent: Artifact,

    // An OCI archive whose one layer holds `capsid-isolate`, the image that
    // script hosts run.
    pub script_host: Artifact,

    // An OCI archive of BuildKit, runc, and the `capsid-build` wrapper, the
    // image that `capsid build` runs.
    pub build: Artifact,
}

#[derive(Deserialize)]
struct Manifest {
    schema_version: u32,
    guest_protocol_version: u32,
    builder_protocol_version: u32,
    preparer: String,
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
            || manifest.schema_version != builder::BUNDLE_SCHEMA_VERSION
            || manifest.builder_protocol_version != builder::VERSION
            || manifest.preparer != builder::PREPARER
            || manifest.architecture != ARCHITECTURE
            || manifest.firecracker_version != firecracker::VERSION
        {
            return Err(Error::from(ImageFailure::new(
                FailureCategory::GuestIncompatible,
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
                return Err(Error::internal(format!(
                    "guest asset exceeds {} MiB",
                    MAX_ASSET_BYTES / MIB
                )));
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
            script_host: asset(SCRIPT_HOST_ARCHIVE)?,
            build: asset(BUILD_ARCHIVE)?,
        })
    }

    // Covers every file, so two hosts with the same fingerprint run the same
    // guest code under every runtime.
    pub(crate) fn fingerprint(&self) -> String {
        ContentDigest::of(
            format!(
                "{}:{}:{}:{}:{}:{}:builder-v1:guest-v{}",
                self.kernel.digest.hex(),
                self.builder.digest.hex(),
                self.runtime.digest.hex(),
                self.agent.digest.hex(),
                self.script_host.digest.hex(),
                self.build.digest.hex(),
                capsid_protocol::VERSION,
            )
            .as_bytes(),
        )
        .hex()
        .to_owned()
    }
}
