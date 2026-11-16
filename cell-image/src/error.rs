use std::io;

use cell_protocol::{DigestError, image::FailureCategory};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("image I/O: {0}")]
    Io(#[from] io::Error),

    #[error("image JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("image document: {0}")]
    Spec(#[from] cell_oci_spec::Error),

    #[error("invalid OCI digest: {0}")]
    Digest(#[from] DigestError),

    #[error("invalid archive stream: {0}")]
    Archive(#[source] io::Error),

    #[error("invalid OCI image: {0}")]
    Invalid(String),

    #[error("OCI image exceeds {0}")]
    Limit(&'static str),

    #[error("unsupported image platform: {0}")]
    UnsupportedPlatform(&'static str),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn category(&self) -> FailureCategory {
        match self {
            Self::UnsupportedPlatform(_) => FailureCategory::GuestIncompatible,
            Self::Limit(_) => FailureCategory::ResourceLimit,
            Self::Json(_)
            | Self::Spec(_)
            | Self::Digest(_)
            | Self::Archive(_)
            | Self::Invalid(_) => FailureCategory::InvalidInput,
            Self::Io(error) => match error.kind() {
                io::ErrorKind::InvalidData
                | io::ErrorKind::InvalidInput
                | io::ErrorKind::UnexpectedEof => FailureCategory::InvalidInput,
                io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory => {
                    FailureCategory::ResourceLimit
                }
                io::ErrorKind::TimedOut => FailureCategory::DeadlineExceeded,
                _ => FailureCategory::ConversionFailed,
            },
        }
    }
}

pub(crate) fn invalid(reason: impl Into<String>) -> Error {
    Error::Invalid(reason.into())
}

pub(crate) fn input_error(error: io::Error) -> Error {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(current) = cause {
        if let Some(io) = current.downcast_ref::<io::Error>()
            && (io.raw_os_error().is_some()
                || matches!(
                    io.kind(),
                    io::ErrorKind::StorageFull
                        | io::ErrorKind::OutOfMemory
                        | io::ErrorKind::TimedOut
                ))
        {
            return Error::Io(error);
        }

        cause = current.source();
    }
    Error::Archive(error)
}
