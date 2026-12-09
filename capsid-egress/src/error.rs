use std::{io, result};

use capsid_core::{Categorized, Category, Failure, io_category};
use hyper::http;
use tokio::task::JoinError;

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Client(capsid_client::Error),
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
            Self::Io(error) => io_category(error),
            Self::Json(error) if error.is_io() => Category::Internal,
            Self::Json(_) => Category::InvalidInput,
            Self::Model(error) => error.category(),
            Self::Protocol(error) => error.category(),
            Self::Host(error) => error.category(),
            Self::Client(error) => error.category(),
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

impl From<capsid_client::Error> for Error {
    fn from(error: capsid_client::Error) -> Self {
        match error {
            capsid_client::Error::Io(error) => Self::Io(error),
            error => Self::Client(error),
        }
    }
}

impl From<http::Error> for Error {
    fn from(error: http::Error) -> Self {
        Self::internal("HTTP response construction failed").with_source(error)
    }
}

impl From<JoinError> for Error {
    fn from(error: JoinError) -> Self {
        Self::internal("background task failed").with_source(error)
    }
}
