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

    #[error(transparent)]
    Identity(capsid_identity::Error),
}

impl Error {
    capsid_core::failure_constructors!();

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
            Self::Identity(error) => error.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

capsid_core::wrapped_errors!(Error { Host(capsid_host), Client(capsid_client), Identity(capsid_identity) });

capsid_core::failure_conversions!(Error);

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
