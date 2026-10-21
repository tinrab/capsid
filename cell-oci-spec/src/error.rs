//! Structured parsing and validation failures.

/// Stable categories for document validation failures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidationKind {
    /// A mandatory value is absent or empty.
    Missing,
    /// A value violates its wire format.
    Invalid,
    /// A number exceeds the format's bounds.
    OutOfRange,
    /// Two properties conflict or an identifier appears twice.
    Conflict,
    /// A document version is unsupported.
    Version,
}

/// A document rule failure with a JSON Pointer path.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{path}: {message}")]
pub struct ValidationError {
    /// JSON Pointer locating the offending field.
    pub path: String,
    /// Machine-readable failure category.
    pub kind: ValidationKind,
    /// Rule description, without untrusted input values.
    pub message: &'static str,
}

impl ValidationError {
    pub(crate) fn new(kind: ValidationKind, message: &'static str) -> Self {
        Self {
            path: String::new(),
            kind,
            message,
        }
    }
    /// Attach a field or array index while preserving its original path.
    pub fn at(mut self, segment: impl AsRef<str>) -> Self {
        let escaped = segment.as_ref().replace('~', "~0").replace('/', "~1");
        self.path = format!("/{escaped}{}", self.path);
        self
    }
}

/// Parsing, semantic validation, or encoding failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// JSON decoding failed at the given field path.
    #[error("{path}: invalid OCI JSON")]
    Decode {
        /// Field path produced by Serde.
        path: String,
        /// Original JSON error with its line and column.
        #[source]
        source: serde_json::Error,
    },
    /// Decoding succeeded but the document violates an intrinsic rule.
    #[error(transparent)]
    Validation(#[from] ValidationError),
    /// JSON encoding failed.
    #[error("OCI JSON encoding failed")]
    Encode(#[source] serde_json::Error),
}
