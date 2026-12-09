use std::borrow::Cow;

use capsid_core::Category;
use capsid_protocol::{DigestError, Error as ProtocolError};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(Cow<'static, str>),

    #[error("{0}")]
    Unsupported(Cow<'static, str>),

    #[error("{0}")]
    Denied(Cow<'static, str>),

    #[error("{0}")]
    Internal(Cow<'static, str>),

    #[error("state record encoding")]
    Encoding(#[from] serde_json::Error),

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
    pub fn invalid(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Invalid(message.into())
    }

    pub fn denied(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Denied(message.into())
    }

    pub fn unsupported(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Unsupported(message.into())
    }

    pub fn internal(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Internal(message.into())
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Invalid(_) | Self::PolicyReference(_) => Category::InvalidInput,
            Self::Unsupported(_) => Category::Unsupported,
            Self::Denied(_) => Category::PermissionDenied,
            Self::Internal(_) | Self::Encoding(_) => Category::Internal,
            Self::Protocol(error) => error.category(),
            Self::Digest(_) | Self::Oci(_) | Self::Schedule(_) | Self::TimeZone(_) => {
                Category::InvalidInput
            }
        }
    }
}

impl From<capsid_core::UnknownName> for Error {
    fn from(error: capsid_core::UnknownName) -> Self {
        Self::Invalid(error.to_string().into())
    }
}

impl From<capsid_core::range::OutOfRange> for Error {
    fn from(error: capsid_core::range::OutOfRange) -> Self {
        Self::Invalid(error.to_string().into())
    }
}
