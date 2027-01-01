use std::{
    fs::{self, File},
    io,
    path::{Component, Path, PathBuf},
};

use capsid_core::{Category, io_category};
use capsid_host::verified;
use capsid_protocol::ContentDigest;
use rustix::io::Errno;
use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum ArtifactError {
    #[error("{path}")]
    Io { path: PathBuf, source: io::Error },

    #[error("asset paths must stay within the bundle's directory")]
    Path,

    #[error("an asset's symlink leaves the bundle's directory")]
    Escape,

    #[error("{path}: the size or the type of the file doesn't match")]
    Size { path: PathBuf },

    #[error("{path}: the content differs from its digest")]
    Checksum { path: PathBuf },
}

impl ArtifactError {
    pub fn category(&self) -> Category {
        match self {
            Self::Io { source, .. } => io_category(source),
            _ => Category::InvalidInput,
        }
    }
}

fn io_error(path: &Path) -> impl FnOnce(io::Error) -> ArtifactError + '_ {
    move |source| ArtifactError::Io {
        path: path.to_owned(),
        source,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub path: PathBuf,

    pub digest: ContentDigest,

    pub size_bytes: u64,
}

impl Artifact {
    // Returns the artifact with its path resolved inside `root`, after checking
    // the file type and size but not the content.
    pub fn resolve(&self, root: &Path) -> Result<Self, ArtifactError> {
        if self.path.as_os_str().is_empty()
            || self
                .path
                .components()
                .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(ArtifactError::Path);
        }

        let input = root.join(&self.path);
        let path = fs::canonicalize(&input).map_err(io_error(&input))?;
        if !path.starts_with(root) {
            return Err(ArtifactError::Escape);
        }

        let metadata = fs::metadata(&path).map_err(io_error(&path))?;
        if !metadata.is_file() || self.size_bytes == 0 || metadata.len() != self.size_bytes {
            return Err(ArtifactError::Size { path });
        }
        Ok(Self {
            path,
            digest: self.digest.clone(),
            size_bytes: self.size_bytes,
        })
    }

    // Hashes the file unless it was verified and is unchanged since.
    pub fn verify(&self) -> Result<(), ArtifactError> {
        let mut source = File::open(&self.path).map_err(io_error(&self.path))?;
        let metadata = source.metadata().map_err(io_error(&self.path))?;
        if !metadata.is_file() || metadata.len() != self.size_bytes {
            return Err(ArtifactError::Size {
                path: self.path.clone(),
            });
        }

        if verified::is_verified(&source, &metadata, &self.digest) {
            return Ok(());
        }

        if ContentDigest::read(&mut source).map_err(io_error(&self.path))? != self.digest {
            return Err(ArtifactError::Checksum {
                path: self.path.clone(),
            });
        }

        verified::record_verified(&source, &metadata, &self.digest);
        Ok(())
    }

    pub fn install(&self, target: &Path) -> Result<(), ArtifactError> {
        match fs::hard_link(&self.path, target) {
            Ok(()) => Ok(()),
            Err(error) if error.raw_os_error() == Some(Errno::XDEV.raw_os_error()) => {
                fs::copy(&self.path, target).map_err(io_error(target))?;
                let installed = Self {
                    path: target.to_owned(),
                    ..self.clone()
                };
                installed.verify()?;
                File::open(target)
                    .and_then(|file| file.sync_all())
                    .map_err(io_error(target))
            }
            Err(source) => Err(io_error(target)(source)),
        }
    }
}
