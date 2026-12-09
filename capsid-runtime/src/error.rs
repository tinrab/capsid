use std::{io, result};

use bollard::errors;
use capsid_core::{Categorized, Category, Failure, io_category};
use capsid_model::PendingReason;
use nix::errno::Errno;

use crate::artifact::ArtifactError;

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Pending(#[from] PendingReason),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Digest(#[from] capsid_protocol::DigestError),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Artifact(#[from] ArtifactError),

    #[error(transparent)]
    Docker(#[from] errors::Error),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            Self::Failure(failure) => failure.into_io(),
            error => Failure::wrap(error).into_io(),
        }
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Pending(_) => Category::Busy,
            Self::Io(error) => io_category(error),
            Self::Json(_) | Self::Digest(_) => Category::InvalidInput,
            Self::Model(error) => error.category(),
            Self::Protocol(error) => error.category(),
            Self::Host(error) => error.category(),
            Self::Artifact(error) => error.category(),
            Self::Docker(errors::Error::DockerResponseServerError { status_code, .. }) => {
                match Category::from_status(*status_code) {
                    Category::NotFound => Category::NotFound,
                    Category::Conflict => Category::Conflict,
                    _ => Category::Internal,
                }
            }
            Self::Docker(_) => Category::Internal,
            Self::Image(error) => error.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<capsid_host::Error> for Error {
    fn from(error: capsid_host::Error) -> Self {
        match error {
            capsid_host::Error::Io(error) => Self::Io(error),
            error => Self::Host(error),
        }
    }
}

capsid_core::errno_conversion!(Error);

impl From<Errno> for Error {
    fn from(error: Errno) -> Self {
        Self::Io(error.into())
    }
}
