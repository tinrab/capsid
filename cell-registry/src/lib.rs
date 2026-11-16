mod image;
mod reference;
mod transport;

use cell_protocol::image::FailureCategory;

pub use image::{Metadata, ResolvedImage};
pub use reference::RegistryReference;
pub use transport::{Credentials, RegistryClient, RegistryOptions, RegistrySession};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid registry input: {0}")]
    Invalid(&'static str),

    #[error("invalid OCI value: {0}")]
    Oci(#[from] cell_oci_spec::ValidationError),

    #[error("invalid registry URL: {0}")]
    Url(#[from] url::ParseError),

    #[error("invalid registry header: {0}")]
    Header(#[from] reqwest::header::InvalidHeaderValue),

    #[error("unreadable registry header: {0}")]
    HeaderText(#[from] reqwest::header::ToStrError),

    #[error("invalid registry JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("invalid root certificate: {0}")]
    Certificate(#[source] reqwest::Error),

    #[error("registry content exceeds {0}")]
    Limit(&'static str),

    #[error("registry transport failed: {0}")]
    Transport(#[source] reqwest::Error),

    #[error("registry acquisition deadline expired")]
    Timeout,

    #[error("registry returned HTTP {0}")]
    Status(u16),

    #[error("registry content size or checksum mismatch")]
    Integrity,

    #[error(transparent)]
    Image(#[from] cell_image::Error),

    #[error("registry staging: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn category(&self) -> FailureCategory {
        match self {
            Self::Invalid(_)
            | Self::Oci(_)
            | Self::Url(_)
            | Self::Header(_)
            | Self::HeaderText(_)
            | Self::Json(_)
            | Self::Certificate(_)
            | Self::Integrity => FailureCategory::InvalidInput,
            Self::Limit(_) => FailureCategory::ResourceLimit,
            Self::Timeout => FailureCategory::DeadlineExceeded,
            Self::Transport(_) | Self::Status(_) => FailureCategory::ContentUnavailable,
            Self::Image(error) => error.category(),
            Self::Io(_) => FailureCategory::Unclassified,
        }
    }
}

impl From<cell_protocol::DigestError> for Error {
    fn from(error: cell_protocol::DigestError) -> Self {
        Self::Image(error.into())
    }
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else {
            Self::Transport(error)
        }
    }
}
