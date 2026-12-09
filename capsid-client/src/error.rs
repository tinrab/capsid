use std::io;

use capsid_core::{Categorized, Category, Failure, io_category};
use capsid_model::api::{ErrorBody, NOT_LEADER};
use hyper::StatusCode;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("{NOT_LEADER}")]
    NotLeader,

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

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
    capsid_core::failure_constructors!();

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            Self::Failure(failure) => failure.into_io(),
            error => Failure::wrap(error).into_io(),
        }
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::NotLeader => Category::Busy,
            Self::Io(error) => io_category(error),
            Self::Json(_) | Self::Digest(_) => Category::InvalidInput,
            Self::Host(error) => error.category(),
            Self::Model(error) => error.category(),
            Self::Protocol(error) => error.category(),
            Self::Files(error) => error.category(),
            Self::Image(error) => error.category(),
        }
    }

    // The error a daemon reply with a non-success status carries.
    pub(crate) fn response(status: StatusCode, bytes: &[u8]) -> Self {
        if status == StatusCode::MISDIRECTED_REQUEST {
            return Self::NotLeader;
        }

        match serde_json::from_slice::<ErrorBody<'_>>(bytes) {
            Ok(body) => Self::failure(body.category, body.error.into_owned()),
            Err(_) => Self::failure(
                Category::from_status(status.as_u16()),
                String::from_utf8_lossy(bytes).into_owned(),
            ),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<capsid_host::Error> for Error {
    fn from(error: capsid_host::Error) -> Self {
        match error {
            capsid_host::Error::Io(error) => Self::Io(error),
            error => Self::Host(error),
        }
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

capsid_core::errno_conversion!(Error);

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
