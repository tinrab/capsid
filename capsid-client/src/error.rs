use std::{io, result};

use capsid_core::{Categorized, Category, Failure, io_category};
use capsid_model::api::{FailureBody, NOT_LEADER};
use hyper::StatusCode;
use tokio::task::JoinError;

pub type Result<T, E = Error> = result::Result<T, E>;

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
    Files(capsid_file::Error),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::NotLeader => Category::Busy,
            Self::Io(error) => io_category(error),
            // The JSON that this crate reads is what the daemon wrote, except a
            // credentials file, which has an error of its own.
            Self::Json(_) => Category::Internal,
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

        match serde_json::from_slice::<FailureBody<'_>>(bytes) {
            Ok(body) => Self::failure(body.failure, body.reason.into_owned()),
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

impl From<JoinError> for Error {
    fn from(error: JoinError) -> Self {
        Self::internal("background task failed").with_source(error)
    }
}

capsid_core::wrapped_errors!(Error { Host(capsid_host), Files(capsid_file) });

capsid_core::failure_conversions!(Error);

capsid_core::errno_conversion!(Error);
