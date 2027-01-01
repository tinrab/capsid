use std::{collections::BTreeMap, fs, path::Path};

use capsid_artifact::ImageCache;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{ARCHITECTURE, versions};
use capsid_protocol::{
    ContentDigest, builder,
    image::{FailureCategory, ImageFailure},
};
use capsid_runtime::{Artifact, GuestAssets, GuestBundle, firecracker};
use serde::{Deserialize, Serialize};

const MAX_ASSET_BYTES: u64 = 512 * MIB;

// Starting value: a release every few weeks for a year.
const MAX_EARLIER_BUNDLES: usize = 32;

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

impl Manifest {
    fn load(path: &Path) -> Result<Self> {
        let manifest: Self = capsid_host::read_json(path)?;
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
        Ok(manifest)
    }

    fn asset(&self, root: &Path, name: &str) -> Result<Artifact> {
        let declared = self.artifacts.get(name).ok_or_else(|| {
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
    }
}

pub fn guest_assets(path: &Path) -> Result<GuestAssets> {
    let path = fs::canonicalize(path)?;
    let root = path
        .parent()
        .ok_or_else(|| Error::internal("guest asset manifest has no directory"))?;
    let manifest = Manifest::load(&path)?;
    let asset = |name| manifest.asset(root, name);
    let mut assets = GuestAssets {
        fingerprint: String::new(),
        agent: asset("capsid-agent")?,
        kernel: asset("vmlinux")?,
        runtime_disk: asset("runtime.ext4")?,
        builder_disk: asset("builder.ext4")?,
        script_host: asset("capsid-isolate.oci.tar")?,
        build: asset("buildkit.oci.tar")?,
        earlier: Vec::new(),
    };
    assets.fingerprint = fingerprint(&assets);
    Ok(assets)
}

fn fingerprint(assets: &GuestAssets) -> String {
    ContentDigest::of(
        format!(
            "{}:{}:{}:{}:{}:{}:builder-v{}:guest-v{}",
            assets.kernel.digest.hex(),
            assets.builder_disk.digest.hex(),
            assets.runtime_disk.digest.hex(),
            assets.agent.digest.hex(),
            assets.script_host.digest.hex(),
            assets.build.digest.hex(),
            builder::VERSION,
            capsid_protocol::VERSION,
        )
        .as_bytes(),
    )
    .hex()
    .to_owned()
}

// Copies what VMs boot into the worker's cache, where a checkpoint that names
// it keeps it after an upgrade.
pub fn install_assets(root: &StateRoot, assets: &mut GuestAssets) -> Result<()> {
    let cache = ImageCache::open(root);
    for asset in [
        &mut assets.kernel,
        &mut assets.runtime_disk,
        &mut assets.builder_disk,
    ] {
        *asset = cache.install(asset)?;
    }
    remember_bundle(root, assets)
}

// The bundles a worker had, newest first, under one guest protocol.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GuestBundles {
    schema_version: u32,

    guest_protocol: u32,

    bundles: Vec<GuestBundle>,
}

// Adds the bundles this worker had before to `assets`, and remembers its own
// for the releases after this one. An agent of another protocol can't talk to
// this host, so a change of the protocol forgets them.
fn remember_bundle(root: &StateRoot, assets: &mut GuestAssets) -> Result<()> {
    let own = assets.bundle();
    let known = capsid_host::read_json_optional::<GuestBundles>(&root.guest_bundles())?;
    let mut bundles = known
        .filter(|known| {
            known.schema_version == versions::STATE_RECORD
                && known.guest_protocol == capsid_protocol::VERSION
        })
        .map_or_else(Vec::new, |known| known.bundles);
    bundles.retain(|bundle| *bundle != own);
    bundles.truncate(MAX_EARLIER_BUNDLES);
    assets.earlier.clone_from(&bundles);
    bundles.insert(0, own);
    Ok(capsid_host::atomic_json(
        &root.guest_bundles(),
        &GuestBundles {
            schema_version: versions::STATE_RECORD,
            guest_protocol: capsid_protocol::VERSION,
            bundles,
        },
    )?)
}
