use std::{borrow::Cow, error::Error as StdError, io};

use capsid_core::{Category, ErrorReport as _};
use capsid_model::api::{ErrorBody, NOT_LEADER};
use hyper::StatusCode;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{message}")]
    Rejected {
        category: Category,
        message: Cow<'static, str>,
    },

    #[error("{message}")]
    Context {
        category: Category,
        message: Cow<'static, str>,
        source: Box<dyn StdError + Send + Sync>,
    },

    #[error("{NOT_LEADER}")]
    NotLeader,

    #[error(transparent)]
    Io(io::Error),

    #[error(transparent)]
    Host(#[from] capsid_host::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Digest(#[from] capsid_protocol::DigestError),

    #[error(transparent)]
    Files(#[from] capsid_file::Error),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),
}

impl Error {
    pub fn new(category: Category, message: impl Into<Cow<'static, str>>) -> Self {
        Self::Rejected {
            category,
            message: message.into(),
        }
    }

    pub(crate) fn invalid(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::InvalidInput, message)
    }

    pub(crate) fn conflict(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Conflict, message)
    }

    pub(crate) fn denied(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::PermissionDenied, message)
    }

    pub(crate) fn unsupported(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Unsupported, message)
    }

    pub(crate) fn internal(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Internal, message)
    }

    pub fn with_source(self, source: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        let source = source.into();
        match self {
            Self::Rejected { category, message } => Self::Context {
                category,
                message,
                source,
            },
            error => Self::Context {
                category: error.category(),
                message: error.report().to_string().into(),
                source,
            },
        }
    }

    pub fn context(self, message: impl Into<Cow<'static, str>>) -> Self {
        Self::Context {
            category: self.category(),
            message: message.into(),
            source: Box::new(self),
        }
    }

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            error => io::Error::new(error.category().io_kind(), error),
        }
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Rejected { category, .. } | Self::Context { category, .. } => *category,
            Self::NotLeader => Category::Busy,
            Self::Io(error) => io_category(error),
            Self::Host(error) => error.category(),
            Self::Model(error) => error.category(),
            Self::Protocol(error) => error.category(),
            Self::Digest(_) => Category::InvalidInput,
            Self::Files(error) => files_category(error),
            Self::Image(error) => Category::from(error.category()),
        }
    }

    // The error a daemon reply with a non-success status carries.
    pub(crate) fn response(status: StatusCode, bytes: &[u8]) -> Self {
        if status == StatusCode::MISDIRECTED_REQUEST {
            return Self::NotLeader;
        }

        match serde_json::from_slice::<ErrorBody<'_>>(bytes) {
            Ok(body) => Self::new(body.category, body.error.into_owned()),
            Err(_) => Self::new(
                Category::from_status(status.as_u16()),
                String::from_utf8_lossy(bytes).into_owned(),
            ),
        }
    }
}

fn io_category(error: &io::Error) -> Category {
    error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<Error>())
        .map_or_else(|| Category::from_io_kind(error.kind()), Error::category)
}

fn files_category(error: &capsid_file::Error) -> Category {
    match error {
        capsid_file::Error::Io(error) => io_category(error),
        capsid_file::Error::Json(_)
        | capsid_file::Error::Nul(_)
        | capsid_file::Error::Invalid(_) => Category::InvalidInput,
        capsid_file::Error::Source(_) => Category::Internal,
        capsid_file::Error::Interrupted { source, .. } => files_category(source),
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        if !error.get_ref().is_some_and(|inner| inner.is::<Self>()) {
            return Self::Io(error);
        }

        match error.into_inner().map(|inner| inner.downcast::<Self>()) {
            Some(Ok(error)) => *error,
            _ => Self::internal("wrapped error was lost"),
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Io(error.into())
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::internal("background task failed").with_source(error)
    }
}

impl From<capsid_core::thread::Panicked> for Error {
    fn from(error: capsid_core::thread::Panicked) -> Self {
        Self::internal(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_response_body_keeps_its_category() -> Result {
        let body = ErrorBody {
            error: "taken".into(),
            category: Category::Conflict,
        };
        let error = Error::response(StatusCode::SERVICE_UNAVAILABLE, &serde_json::to_vec(&body)?);
        assert_eq!(error.category(), Category::Conflict);
        assert_eq!(error.to_string(), "taken");
        let text = Error::response(StatusCode::NOT_FOUND, b"plain text");
        assert_eq!(text.category(), Category::NotFound);
        let moved = Error::response(StatusCode::MISDIRECTED_REQUEST, b"");
        assert!(matches!(moved, Error::NotLeader));
        Ok(())
    }

    #[test]
    fn test_an_error_survives_an_io_round_trip() {
        let wrapped = Error::conflict("taken").into_io();
        assert_eq!(wrapped.kind(), Category::Conflict.io_kind());
        assert_eq!(Error::from(wrapped).category(), Category::Conflict);
    }
}
