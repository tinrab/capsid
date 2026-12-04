use std::{borrow::Cow, error::Error as StdError, fmt, io};

use capsid_protocol::{DigestError, image::FailureCategory};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("image I/O")]
    Io(#[from] io::Error),

    #[error("image JSON")]
    Json(#[from] serde_json::Error),

    #[error("image document")]
    Spec(#[from] capsid_oci_spec::Error),

    #[error("invalid OCI digest")]
    Digest(#[from] DigestError),

    #[error("invalid archive stream")]
    Archive(#[source] io::Error),

    #[error("{0}")]
    Invalid(Cow<'static, str>),

    #[error("OCI image exceeds {0}")]
    Limit(Limit),

    #[error("unsupported image platform: {0}")]
    UnsupportedPlatform(&'static str),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit {
    DescriptorBytes,

    IndexDescriptors,

    IndexDepth,

    Layers,

    SourceBytes,

    ExpandedBytes,

    LayerFiles,

    LayoutFiles,

    TransportEntries,

    TransportBytes,

    TransferBytes,
}

impl fmt::Display for Limit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::DescriptorBytes => "the descriptor byte limit",
            Self::IndexDescriptors => "the image index descriptor budget",
            Self::IndexDepth => "the image index depth or descriptor budget",
            Self::Layers => "the layer count limit",
            Self::SourceBytes => "the source byte limit",
            Self::ExpandedBytes => "the expanded layer byte limit",
            Self::LayerFiles => "the layer file count limit",
            Self::LayoutFiles => "the OCI layout file count limit",
            Self::TransportEntries => "the transport entry limit",
            Self::TransportBytes => "the transport byte limit",
            Self::TransferBytes => "the transfer byte limit",
        })
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}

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

pub(crate) fn invalid(reason: impl Into<Cow<'static, str>>) -> Error {
    Error::Invalid(reason.into())
}

pub(crate) fn input_error(error: io::Error) -> Error {
    let mut cause: Option<&(dyn StdError + 'static)> = Some(&error);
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
