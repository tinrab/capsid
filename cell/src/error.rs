//! Error categories retained across local HTTP and SSH transport boundaries.

use serde::{Deserialize, Serialize};
use std::{error::Error, fmt, io};

use crate::store::StoreError;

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
    /// Classify a response that carries no Cell error body.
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
    pub(crate) fn retained(mut error: &(dyn Error + 'static)) -> Option<Self> {
        for _ in 0..16 {
            if let Some(boundary) = error.downcast_ref::<BoundaryError>() {
                return Some(boundary.code);
            }
            // A store rejection wrapped as an I/O error keeps its category.
            if let Some(store) = error.downcast_ref::<StoreError>() {
                return Some(Self::from_store(store));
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

/// Classified error body shared by every Cell HTTP boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoundaryError {
    /// A safe diagnostic suitable for the caller.
    pub error: String,
    /// Stable category independent of the diagnostic wording.
    pub code: Category,
}
impl BoundaryError {
    /// Construct a classified diagnostic.
    pub fn new(code: Category, error: impl Into<String>) -> Self {
        Self {
            code,
            error: error.into(),
        }
    }
    /// Decode a response. Bodies not produced by Cell, such as framework rejections,
    /// are classified by their HTTP status.
    pub fn response(status: u16, bytes: &[u8]) -> io::Error {
        serde_json::from_slice::<Self>(bytes)
            .unwrap_or_else(|_| {
                Self::new(
                    Category::from_status(status),
                    String::from_utf8_lossy(bytes).into_owned(),
                )
            })
            .into_io()
    }
    /// Convert to an I/O error without flattening its category.
    pub fn into_io(self) -> io::Error {
        io::Error::new(self.code.io_kind(), self)
    }
}
impl fmt::Display for BoundaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.error)
    }
}
impl Error for BoundaryError {}

impl Category {
    /// Classify a store rejection.
    pub(crate) fn from_store(error: &StoreError) -> Self {
        match error {
            StoreError::NotFound { .. } => Self::NotFound,
            StoreError::Busy(_) => Self::Busy,
            StoreError::QuotaExceeded(_) => Self::QuotaExceeded,
            StoreError::Conflict(_) => Self::Conflict,
            StoreError::Io(error) => Self::from_io(error),
            StoreError::Sqlite(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) =>
            {
                Self::StorageFull
            }
            _ => Self::Internal,
        }
    }
}

impl From<StoreError> for BoundaryError {
    fn from(error: StoreError) -> Self {
        Self::new(Category::from_store(&error), error.to_string())
    }
}

impl From<StoreError> for io::Error {
    fn from(error: StoreError) -> Self {
        BoundaryError::from(error).into_io()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wrapped_store_rejection_keeps_its_category() {
        let wrapped = io::Error::other(StoreError::Conflict("taken".into()));
        assert_eq!(Category::from_io(&wrapped), Category::Conflict);
        let twice = io::Error::other(io::Error::other(StoreError::Busy("full")));
        assert_eq!(Category::from_io(&twice), Category::Busy);
        let converted: io::Error = StoreError::QuotaExceeded("spent").into();
        assert_eq!(Category::from_io(&converted), Category::QuotaExceeded);
        assert_eq!(
            Category::from_io(&io::Error::other("unclassified")),
            Category::Internal
        );
    }
}
