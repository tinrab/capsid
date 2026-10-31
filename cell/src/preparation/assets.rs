use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use cell_image::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{host, image};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Asset {
    pub path: PathBuf,
    pub sha256: String,
    pub size_bytes: u64,
}

#[cfg(test)]
mod install_tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    #[test]
    fn management_artifacts_copy_across_filesystems_and_reject_changed_bytes() -> io::Result<()> {
        let input = tempfile::tempdir()?;
        let output = tempfile::tempdir_in("/dev/shm")?;
        assert_ne!(
            fs::metadata(input.path())?.dev(),
            fs::metadata(output.path())?.dev()
        );
        let path = input.path().join("runtime");
        let bytes = vec![0x5a; 256 * 1024];
        fs::write(&path, &bytes)?;
        let asset = Asset {
            path: path.clone(),
            sha256: ContentDigest::read(bytes.as_slice())?.hex().to_owned(),
            size_bytes: bytes.len() as u64,
        };
        asset.install(&output.path().join("verified"))?;
        assert_eq!(fs::read(output.path().join("verified"))?, bytes);
        fs::write(&path, vec![0x6b; bytes.len()])?;
        assert!(asset.install(&output.path().join("changed")).is_err());
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Assets {
    pub kernel: Asset,
    pub builder: Asset,
    pub runtime: Asset,
    /// The static guest agent, run as PID 1 of containers.
    pub agent: Asset,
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
    artifacts: BTreeMap<String, Asset>,
}

impl Assets {
    pub fn load(path: &Path) -> io::Result<Self> {
        let path = fs::canonicalize(path)?;
        let root = path
            .parent()
            .ok_or_else(|| io::Error::other("guest asset manifest has no directory"))?;
        let manifest: Manifest = host::read_json(&path)?;
        if manifest.guest_protocol_version != cell_protocol::VERSION
            || manifest.schema_version != cell_image::builder::BUNDLE_SCHEMA_VERSION
            || manifest.builder_protocol_version != cell_image::builder::BUILDER_PROTOCOL_VERSION
            || manifest.preparer.as_deref() != Some(cell_image::builder::PREPARER)
            || manifest.architecture != cell_image::ARCHITECTURE
            || manifest.firecracker_version != cell_image::FIRECRACKER_VERSION
        {
            return Err(io::Error::other(cell_image::failure::ImageFailure::new(
                cell_image::failure::FailureCategory::GuestIncompatible,
                "incompatible guest asset bundle; rebuild it with scripts/build_builder.py",
            )));
        }
        let asset = |name: &str| -> io::Result<Asset> {
            let mut asset = manifest.artifacts.get(name).cloned().ok_or_else(|| {
                io::Error::other(format!(
                    "guest asset bundle is missing {name}; rebuild it with scripts/build_builder.py"
                ))
            })?;
            asset.path = fs::canonicalize(root.join(&asset.path))?;
            if !asset.path.starts_with(root)
                || !image::valid_content_id(&asset.sha256)
                || asset.size_bytes > 512 * 1024 * 1024
            {
                return Err(io::Error::other(
                    "invalid guest asset path, size, or identity",
                ));
            }
            asset.verify()?;
            Ok(asset)
        };
        Ok(Self {
            kernel: asset("vmlinux")?,
            builder: asset("builder.ext4")?,
            runtime: asset("runtime.ext4")?,
            agent: asset("cell-agent")?,
        })
    }

    pub fn fingerprint(&self) -> String {
        image::content_id(
            format!(
                "{}:{}:{}:builder-v1:guest-v{}",
                self.kernel.sha256,
                self.builder.sha256,
                self.runtime.sha256,
                cell_protocol::VERSION,
            )
            .as_bytes(),
        )
    }
}

impl Asset {
    pub fn install(&self, target: &Path) -> io::Result<()> {
        match fs::hard_link(&self.path, target) {
            Ok(()) => Ok(()),
            Err(error) if error.raw_os_error() == Some(rustix::io::Errno::XDEV.raw_os_error()) => {
                fs::copy(&self.path, target)?;
                let installed = Self {
                    path: target.to_owned(),
                    ..self.clone()
                };
                installed.verify()?;
                File::open(target)?.sync_all()
            }
            Err(error) => Err(error),
        }
    }
    pub fn verify(&self) -> io::Result<()> {
        let mut source = File::open(&self.path)?;
        if !source.metadata()?.is_file()
            || source.metadata()?.len() != self.size_bytes
            || ContentDigest::read(&mut source)?.hex() != self.sha256
        {
            return Err(io::Error::other(format!(
                "guest asset checksum mismatch: {}",
                self.path.display()
            )));
        }
        Ok(())
    }
}
