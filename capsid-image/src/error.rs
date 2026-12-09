use std::{error::Error as StdError, fmt, io};

use capsid_core::{Categorized, Category, Failure};
use capsid_protocol::{DigestError, image::FailureCategory};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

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

    #[error("OCI image exceeds {0}")]
    Limit(Limit),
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

    MetadataEntries,

    UploadLocationBytes,

    TokenBytes,

    Redirects,

    RedirectLocationBytes,

    ResponseBytes,

    DeclaredResponseBytes,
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
            Self::MetadataEntries => "the metadata collection limit",
            Self::UploadLocationBytes => "the upload location byte limit",
            Self::TokenBytes => "the token byte limit",
            Self::Redirects => "five redirects",
            Self::RedirectLocationBytes => "the redirect location byte limit",
            Self::ResponseBytes => "the response body byte limit",
            Self::DeclaredResponseBytes => "the declared response byte limit",
        })
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => capsid_core::io_category(error),
            error => error.image_category().into(),
        }
    }

    // The finer category an image failure reports to its client.
    pub fn image_category(&self) -> FailureCategory {
        match self {
            Self::Failure(failure) => failure.category().into(),
            Self::Limit(_) => FailureCategory::ResourceLimit,
            Self::Json(_) | Self::Spec(_) | Self::Digest(_) | Self::Archive(_) => {
                FailureCategory::InvalidInput
            }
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

    // An error reading an archive: a system failure stays `Io`, while
    // anything else is a malformed archive.
    pub(crate) fn input(error: io::Error) -> Self {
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
                return Self::Io(error);
            }

            cause = current.source();
        }
        Self::Archive(error)
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
