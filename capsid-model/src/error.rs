use std::{borrow::Cow, io};

use capsid_protocol::{DigestError, Error as ProtocolError, image::FailureCategory, named_enum};
use serde::{Deserialize, Serialize};

pub type Result<T, E = Error> = std::result::Result<T, E>;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Category {
        NotFound = "not_found",
        Conflict = "conflict",
        Busy = "busy",
        QuotaExceeded = "quota_exceeded",
        StorageFull = "storage_full",
        InvalidInput = "invalid_input",
        PermissionDenied = "permission_denied",
        Unauthenticated = "unauthenticated",
        TimedOut = "timed_out",
        Unsupported = "unsupported",
        Internal = "internal",
    }
}

impl Category {
    pub fn is_terminal_startup_rejection(self) -> bool {
        matches!(
            self,
            Self::PermissionDenied
                | Self::InvalidInput
                | Self::Conflict
                | Self::NotFound
                | Self::QuotaExceeded
        )
    }

    pub fn status(self) -> u16 {
        match self {
            Self::InvalidInput => 400,
            Self::Unauthenticated => 401,
            Self::PermissionDenied => 403,
            Self::NotFound => 404,
            Self::Conflict => 409,
            Self::QuotaExceeded => 429,
            Self::Internal => 500,
            Self::Unsupported => 501,
            Self::Busy => 503,
            Self::TimedOut => 504,
            Self::StorageFull => 507,
        }
    }

    pub fn from_status(status: u16) -> Self {
        match status {
            400 | 411 | 413 | 415 | 422 => Self::InvalidInput,
            401 => Self::Unauthenticated,
            403 => Self::PermissionDenied,
            404 => Self::NotFound,
            409 => Self::Conflict,
            429 => Self::QuotaExceeded,
            501 => Self::Unsupported,
            421 | 503 => Self::Busy,
            408 | 504 => Self::TimedOut,
            507 => Self::StorageFull,
            _ => Self::Internal,
        }
    }

    pub fn io_kind(self) -> io::ErrorKind {
        match self {
            Self::NotFound => io::ErrorKind::NotFound,
            Self::Conflict => io::ErrorKind::AlreadyExists,
            Self::Busy => io::ErrorKind::WouldBlock,
            Self::QuotaExceeded => io::ErrorKind::QuotaExceeded,
            Self::StorageFull => io::ErrorKind::StorageFull,
            Self::InvalidInput => io::ErrorKind::InvalidInput,
            Self::PermissionDenied | Self::Unauthenticated => io::ErrorKind::PermissionDenied,
            Self::TimedOut => io::ErrorKind::TimedOut,
            Self::Unsupported => io::ErrorKind::Unsupported,
            Self::Internal => io::ErrorKind::Other,
        }
    }

    pub fn from_io_kind(kind: io::ErrorKind) -> Self {
        match kind {
            io::ErrorKind::NotFound => Self::NotFound,
            io::ErrorKind::AlreadyExists => Self::Conflict,
            io::ErrorKind::WouldBlock => Self::Busy,
            io::ErrorKind::QuotaExceeded => Self::QuotaExceeded,
            io::ErrorKind::StorageFull => Self::StorageFull,
            io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => Self::InvalidInput,
            io::ErrorKind::PermissionDenied => Self::PermissionDenied,
            io::ErrorKind::TimedOut => Self::TimedOut,
            io::ErrorKind::Unsupported => Self::Unsupported,
            _ => Self::Internal,
        }
    }

    pub fn from_protocol(error: &ProtocolError) -> Self {
        if error.is_invalid_input() {
            Self::InvalidInput
        } else {
            Self::Internal
        }
    }

    pub fn from_failure(category: FailureCategory) -> Self {
        match category {
            FailureCategory::InvalidInput | FailureCategory::ResourceLimit => Self::InvalidInput,
            FailureCategory::GuestIncompatible => Self::Unsupported,
            FailureCategory::DeadlineExceeded => Self::TimedOut,
            FailureCategory::Unclassified
            | FailureCategory::ContentUnavailable
            | FailureCategory::ConversionFailed
            | FailureCategory::Interrupted
            | FailureCategory::UnknownOutcome => Self::Internal,
        }
    }
}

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
            Self::Protocol(error) => Category::from_protocol(error),
            Self::Digest(_) | Self::Oci(_) | Self::Schedule(_) | Self::TimeZone(_) => {
                Category::InvalidInput
            }
        }
    }
}
