use std::{io, path::PathBuf};

use capsid_core::{Category, io_category};
use capsid_model::Runtime;
use capsid_protocol::{DigestError, image::ImageFailure};
use capsid_runtime::ArtifactError;

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("{path}")]
    Io { path: PathBuf, source: io::Error },

    #[error("prepared image artifact path must equal its content identity")]
    Uncached,

    #[error("prepared image manifest is too large")]
    TooLarge,

    #[error("prepared image manifest content ID does not match")]
    ManifestDigest,

    #[error("unsupported prepared image manifest, architecture, runtime, or Firecracker version")]
    Unsupported,

    #[error("unsupported container manifest or architecture")]
    UnsupportedContainer,

    #[error("prepared image has an empty application executable")]
    EmptyExecutable,

    #[error("the prepared image is for the {0} runtime")]
    Runtime(Runtime),

    #[error("invalid prepared image manifest")]
    Json(#[from] serde_json::Error),

    #[error("the prepared image manifest {path} does not parse")]
    Damaged {
        path: PathBuf,
        source: serde_json::Error,
    },

    #[error("invalid prepared image digest")]
    Digest(#[from] DigestError),

    #[error("invalid prepared image process")]
    Protocol(#[from] capsid_protocol::Error),

    #[error("invalid prepared image process")]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Artifact(#[from] ArtifactError),

    #[error(transparent)]
    Archive(#[from] capsid_image::Error),

    #[error(transparent)]
    Failure(#[from] ImageFailure),
}

impl ImageError {
    pub fn category(&self) -> Category {
        match self {
            Self::Io { source, .. } | Self::Artifact(ArtifactError::Io { source, .. }) => {
                io_category(source)
            }
            Self::Damaged { .. } => Category::Internal,
            Self::Model(error) => error.category(),
            Self::Archive(error) => error.category(),
            Self::Failure(failure) => Category::from(failure.category),
            _ => Category::InvalidInput,
        }
    }
}
