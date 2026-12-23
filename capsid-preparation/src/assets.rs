use std::{collections::BTreeMap, fs, path::Path};

use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{ARCHITECTURE, versions};
use capsid_protocol::{
    ContentDigest, builder,
    image::{FailureCategory, ImageFailure},
};
use capsid_runtime::{
    Artifact, GuestAssets,
    firecracker::{self, Guest, GuestBundle},
};
use serde::{Deserialize, Serialize};

const MAX_ASSET_BYTES: u64 = 512 * MIB;

// Starting value: a release every few weeks for a year.
const MAX_EARLIER_BUNDLES: usize = 32;

const SCRIPT_HOST_ARCHIVE: &str = "capsid-isolate.oci.tar";

const BUILD_ARCHIVE: &str = "buildkit.oci.tar";

pub fn guest_assets(path: &Path) -> Result<GuestAssets> {
    let assets = Assets::load(path)?;
    Ok(GuestAssets {
        guest: Guest::new(GuestBundle {
            kernel: assets.kernel.digest.clone(),
            runtime: assets.runtime.digest.clone(),
        }),
        fingerprint: assets.fingerprint(),
        agent: assets.agent.path,
    })
}

// The bundles a worker had, newest first, under one guest protocol.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GuestBundles {
    schema_version: u32,

    guest_protocol: u32,

    bundles: Vec<GuestBundle>,
}

// Adds the bundles this worker had before to `guest`, and remembers its own
// for the releases after this one. An agent of another protocol can't talk to
// this host, so a change of the protocol forgets them.
pub fn remember_bundles(root: &StateRoot, guest: &mut Guest) -> Result<()> {
    let known = capsid_host::read_json_optional::<GuestBundles>(&root.guest_bundles())?;
    let mut bundles = known
        .filter(|known| {
            known.schema_version == versions::STATE_RECORD
                && known.guest_protocol == capsid_protocol::VERSION
        })
        .map_or_else(Vec::new, |known| known.bundles);
    bundles.retain(|bundle| *bundle != guest.own);
    bundles.truncate(MAX_EARLIER_BUNDLES);
    guest.earlier.clone_from(&bundles);
    bundles.insert(0, guest.own.clone());
    Ok(capsid_host::atomic_json(
        &root.guest_bundles(),
        &GuestBundles {
            schema_version: versions::STATE_RECORD,
            guest_protocol: capsid_protocol::VERSION,
            bundles,
        },
    )?)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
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
                "{}:{}:{}:{}:{}:{}:builder-v{}:guest-v{}",
                self.kernel.digest.hex(),
                self.builder.digest.hex(),
                self.runtime.digest.hex(),
                self.agent.digest.hex(),
                self.script_host.digest.hex(),
                self.build.digest.hex(),
                builder::VERSION,
                capsid_protocol::VERSION,
            )
            .as_bytes(),
        )
        .hex()
        .to_owned()
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn guest(release: &[u8]) -> Guest {
        Guest::new(GuestBundle {
            kernel: ContentDigest::of(b"kernel"),
            runtime: ContentDigest::of(release),
        })
    }

    #[test]
    fn test_a_worker_remembers_the_bundles_of_earlier_releases() -> Result {
        let directory = tempfile::tempdir()?;
        let root = StateRoot::new(directory.path());
        let remembered = |release: &[u8]| -> Result<Vec<GuestBundle>> {
            let mut guest = guest(release);
            remember_bundles(&root, &mut guest)?;
            Ok(guest.earlier)
        };
        assert_eq!(remembered(b"one")?, []);
        assert_eq!(remembered(b"one")?, []);
        assert_eq!(remembered(b"two")?, [guest(b"one").own]);
        // Going back keeps both.
        assert_eq!(remembered(b"one")?, [guest(b"two").own]);
        assert_eq!(
            remembered(b"three")?,
            [guest(b"one").own, guest(b"two").own]
        );

        let mut stored: GuestBundles = capsid_host::read_json(&root.guest_bundles())?;
        stored.guest_protocol -= 1;
        capsid_host::atomic_json(&root.guest_bundles(), &stored)?;
        assert_eq!(remembered(b"four")?, []);
        Ok(())
    }
}
