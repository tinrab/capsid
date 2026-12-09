use capsid_core::{Categorized, Category, Failure};
use capsid_protocol::{DigestError, Error as ProtocolError};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("state record encoding")]
    Json(#[from] serde_json::Error),

    #[error("invalid egress policy reference")]
    PolicyReference(#[source] Box<Error>),

    #[error(transparent)]
    Protocol(#[from] ProtocolError),

    #[error(transparent)]
    Digest(#[from] DigestError),

    #[error("invalid OCI value")]
    Oci(#[from] capsid_oci_spec::ValidationError),

    #[error("invalid job schedule")]
    Schedule(#[from] croner::CronError),

    #[error("invalid job time zone")]
    TimeZone(#[from] jiff::Error),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::PolicyReference(_) => Category::InvalidInput,
            Self::Json(_) => Category::Internal,
            Self::Protocol(error) => error.category(),
            Self::Digest(_) | Self::Oci(_) | Self::Schedule(_) | Self::TimeZone(_) => {
                Category::InvalidInput
            }
        }
    }
}

impl From<capsid_core::UnknownName> for Error {
    fn from(error: capsid_core::UnknownName) -> Self {
        Self::invalid(error.to_string())
    }
}

impl From<capsid_core::range::OutOfRange> for Error {
    fn from(error: capsid_core::range::OutOfRange) -> Self {
        Self::invalid(error.to_string())
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
