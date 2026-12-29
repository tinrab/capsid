use std::{io, result};

use capsid_core::{Categorized, Category, Failure};
use capsid_image::Limit;
use capsid_protocol::image::{FailureCategory, ImageFailure};
use reqwest::header::{InvalidHeaderValue, ToStrError};
use tokio::time::error::Elapsed;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("invalid OCI value")]
    Oci(#[from] capsid_oci_spec::ValidationError),

    #[error("invalid registry URL")]
    Url(#[from] url::ParseError),

    #[error("invalid registry header")]
    Header(#[from] InvalidHeaderValue),

    #[error("unreadable registry header")]
    HeaderText(#[from] ToStrError),

    #[error("invalid registry JSON")]
    Json(#[from] serde_json::Error),

    #[error("invalid root certificate")]
    Certificate(#[source] reqwest::Error),

    #[error("registry content exceeds {0}")]
    Limit(Limit),

    #[error("registry transport failed")]
    Transport(#[source] reqwest::Error),

    #[error("registry stopped sending")]
    Stalled,

    #[error("registry returned HTTP {0}")]
    Status(u16),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),

    #[error(transparent)]
    Io(#[from] io::Error),
}

pub type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Image(error) => error.category(),
            Self::Io(error) => capsid_core::io_category(error),
            error => error.image_category().into(),
        }
    }

    // The finer category an image failure reports to its client.
    pub fn image_category(&self) -> FailureCategory {
        match self {
            Self::Failure(failure) => failure.category().into(),
            Self::Oci(_)
            | Self::Url(_)
            | Self::Header(_)
            | Self::HeaderText(_)
            | Self::Json(_)
            | Self::Certificate(_) => FailureCategory::InvalidInput,
            Self::Limit(_) => FailureCategory::ResourceLimit,
            Self::Transport(_) | Self::Stalled | Self::Status(_) => {
                FailureCategory::ContentUnavailable
            }
            Self::Image(error) => error.image_category(),
            Self::Io(error) => ImageFailure::from_io(error, FailureCategory::Unclassified).category,
        }
    }

    // Whether a transfer that failed this way may go on where it stopped.
    pub(crate) fn interrupted(&self) -> bool {
        matches!(self, Self::Transport(_) | Self::Stalled)
    }

    pub(crate) fn deadline() -> Self {
        Self::timed_out("registry acquisition deadline expired")
    }

    pub(crate) fn integrity() -> Self {
        Self::invalid("registry content size or checksum mismatch")
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<capsid_protocol::DigestError> for Error {
    fn from(error: capsid_protocol::DigestError) -> Self {
        Self::Image(error.into())
    }
}

impl From<Elapsed> for Error {
    fn from(error: Elapsed) -> Self {
        Self::deadline().with_source(error)
    }
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::deadline().with_source(error)
        } else {
            Self::Transport(error)
        }
    }
}
