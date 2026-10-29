//! Error categories retained across local HTTP and SSH transport boundaries.

use serde::{Deserialize, Serialize};
use std::{fmt, io};

/// Stable categories independent of diagnostic wording.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    /// The selected resource does not exist.
    NotFound,
    /// A request conflicts with accepted state.
    Conflict,
    /// The owner cannot currently admit this operation.
    Busy,
    /// A finite operation allowance is exhausted, independently of server capacity.
    QuotaExceeded,
    /// Durable storage has no capacity.
    StorageFull,
    /// Input failed boundary validation.
    InvalidInput,
    /// The caller lacks authority.
    PermissionDenied,
    /// The outcome may be uncertain because a deadline expired.
    TimedOut,
    /// An internal or unclassified failure.
    Internal,
}

impl Category {
    /// Another startup attempt cannot repair an explicit rejection of unchanged intent.
    pub(crate) fn is_terminal_startup_rejection(self) -> bool {
        matches!(
            self,
            Self::PermissionDenied
                | Self::InvalidInput
                | Self::Conflict
                | Self::NotFound
                | Self::QuotaExceeded
        )
    }

    /// HTTP status associated with this category.
    pub fn status(self) -> u16 {
        match self {
            Self::NotFound => 404,
            Self::Conflict => 409,
            Self::Busy => 503,
            Self::QuotaExceeded => 429,
            Self::StorageFull => 507,
            Self::InvalidInput => 422,
            Self::PermissionDenied => 403,
            Self::TimedOut => 504,
            Self::Internal => 500,
        }
    }
    /// Recover categories from older peers that do not send an error code.
    pub fn from_status(status: u16) -> Self {
        match status {
            404 => Self::NotFound,
            409 => Self::Conflict,
            429 => Self::QuotaExceeded,
            503 => Self::Busy,
            507 => Self::StorageFull,
            400 | 413 | 415 | 422 => Self::InvalidInput,
            401 | 403 => Self::PermissionDenied,
            408 | 504 => Self::TimedOut,
            _ => Self::Internal,
        }
    }
    /// Retain actionable error kinds at existing I/O interfaces.
    pub fn io_kind(self) -> io::ErrorKind {
        match self {
            Self::NotFound => io::ErrorKind::NotFound,
            Self::Conflict => io::ErrorKind::AlreadyExists,
            Self::Busy | Self::QuotaExceeded => io::ErrorKind::WouldBlock,
            Self::StorageFull => io::ErrorKind::StorageFull,
            Self::InvalidInput => io::ErrorKind::InvalidInput,
            Self::PermissionDenied => io::ErrorKind::PermissionDenied,
            Self::TimedOut => io::ErrorKind::TimedOut,
            Self::Internal => io::ErrorKind::Other,
        }
    }
    /// Classify host failures without discarding the original diagnostic.
    pub fn from_io(error: &io::Error) -> Self {
        if let Some(category) = Self::retained(error) {
            return category;
        }
        match error.kind() {
            io::ErrorKind::NotFound => Self::NotFound,
            io::ErrorKind::AlreadyExists => Self::Conflict,
            io::ErrorKind::WouldBlock => Self::Busy,
            io::ErrorKind::StorageFull => Self::StorageFull,
            io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => Self::InvalidInput,
            io::ErrorKind::PermissionDenied => Self::PermissionDenied,
            io::ErrorKind::TimedOut => Self::TimedOut,
            _ => Self::Internal,
        }
    }

    /// Recover a typed boundary rejection through bounded transport wrappers.
    pub(crate) fn retained(mut error: &(dyn std::error::Error + 'static)) -> Option<Self> {
        for _ in 0..16 {
            if let Some(category) = error
                .downcast_ref::<BoundaryError>()
                .and_then(|boundary| boundary.code)
            {
                return Some(category);
            }
            error = if let Some(inner) = error
                .downcast_ref::<io::Error>()
                .and_then(io::Error::get_ref)
            {
                inner
            } else {
                error.source()?
            };
        }
        None
    }
}

/// Wire-compatible error body. Older clients continue reading `error`.
#[derive(Debug, Serialize, Deserialize)]
pub struct BoundaryError {
    /// A safe diagnostic suitable for the caller.
    pub error: String,
    /// Optional for compatibility with older peers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<Category>,
}
impl BoundaryError {
    /// Construct a classified diagnostic.
    pub fn new(code: Category, error: impl Into<String>) -> Self {
        Self {
            code: Some(code),
            error: error.into(),
        }
    }
    /// Decode a response, including legacy JSON and plain-text bodies.
    pub fn response(status: u16, bytes: &[u8]) -> io::Error {
        let mut error = serde_json::from_slice::<Self>(bytes).unwrap_or_else(|_| Self {
            error: String::from_utf8_lossy(bytes).into_owned(),
            code: None,
        });
        let category = *error
            .code
            .get_or_insert_with(|| Category::from_status(status));
        io::Error::new(category.io_kind(), error)
    }
    /// Convert to an I/O error without flattening its category.
    pub fn into_io(self) -> io::Error {
        io::Error::new(self.code.unwrap_or(Category::Internal).io_kind(), self)
    }
}
impl fmt::Display for BoundaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.error)
    }
}
impl std::error::Error for BoundaryError {}

impl From<crate::store::StoreError> for BoundaryError {
    fn from(error: crate::store::StoreError) -> Self {
        use crate::store::StoreError;
        let category = match &error {
            StoreError::NotFound(_)
            | StoreError::TemplateNotFound(_)
            | StoreError::CheckpointNotFound(_)
            | StoreError::RunNotFound(_)
            | StoreError::WorkloadNotFound(_)
            | StoreError::VolumeNotFound(_) => Category::NotFound,
            StoreError::WorkspaceNotFound(_) => Category::NotFound,
            StoreError::Busy(_) => Category::Busy,
            StoreError::QuotaExceeded(_) => Category::QuotaExceeded,
            StoreError::Conflict(_) => Category::Conflict,
            StoreError::Io(error) => Category::from_io(error),
            StoreError::Sqlite(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) =>
            {
                Category::StorageFull
            }
            _ => Category::Internal,
        };
        Self::new(category, error.to_string())
    }
}
