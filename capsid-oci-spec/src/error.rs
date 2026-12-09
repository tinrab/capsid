use std::result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationKind {
    Missing,

    Invalid,

    OutOfRange,

    Conflict,

    Version,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{path}: {message}")]
pub struct ValidationError {
    pub path: String,

    pub kind: ValidationKind,

    pub message: &'static str,
}

impl ValidationError {
    fn new(kind: ValidationKind, message: &'static str) -> Self {
        Self {
            path: String::new(),
            kind,
            message,
        }
    }

    pub(crate) fn invalid(message: &'static str) -> Self {
        Self::new(ValidationKind::Invalid, message)
    }

    #[cfg(feature = "distribution")]
    pub(crate) fn missing(message: &'static str) -> Self {
        Self::new(ValidationKind::Missing, message)
    }

    #[cfg(any(feature = "image", feature = "distribution"))]
    pub(crate) fn conflict(message: &'static str) -> Self {
        Self::new(ValidationKind::Conflict, message)
    }

    pub(crate) fn out_of_range(message: &'static str) -> Self {
        Self::new(ValidationKind::OutOfRange, message)
    }

    pub fn at(mut self, segment: impl AsRef<str>) -> Self {
        let escaped = segment.as_ref().replace('~', "~0").replace('/', "~1");
        self.path = format!("/{escaped}{}", self.path);
        self
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{path}: invalid OCI JSON")]
    Decode {
        path: String,

        #[source]
        source: serde_json::Error,
    },

    #[error(transparent)]
    Validation(#[from] ValidationError),

    #[error("OCI JSON encoding failed")]
    Encode(#[source] serde_json::Error),
}

pub type Result<T, E = Error> = result::Result<T, E>;
