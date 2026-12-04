use std::{error::Error as StdError, io, path::PathBuf};

use capsid_model::{Category, Runtime};
use capsid_protocol::{DigestError, image::ImageFailure};
use capsid_runtime::ArtifactError;

use crate::chain::io_category;

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("{path}")]
    Io { path: PathBuf, source: io::Error },

    #[error("prepared image artifact path must equal its content identity")]
    Uncached,

    #[error("prepared image manifest exceeds 64 KiB")]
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
            Self::Model(error) => error.category(),
            Self::Archive(error) => Category::from_failure(error.category()),
            Self::Failure(failure) => Category::from_failure(failure.category),
            _ => Category::InvalidInput,
        }
    }

    // The wrapped error of a transparent variant, so error chains reach it.
    pub(crate) fn inner(&self) -> &(dyn StdError + 'static) {
        match self {
            Self::Artifact(error) => error,
            Self::Archive(error) => error,
            Self::Failure(failure) => failure,
            error => error,
        }
    }
}
