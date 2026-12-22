use std::{io, result};

use capsid_core::{Categorized, Category, Failure, io_category};

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),

    #[error(transparent)]
    Guest(capsid_guest::Error),
}

pub(crate) type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!(pub(crate));

    pub(crate) fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Json(_) => Category::InvalidInput,
            Self::Image(error) => error.category(),
            Self::Guest(error) => error.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<capsid_guest::Error> for Error {
    fn from(error: capsid_guest::Error) -> Self {
        match error {
            capsid_guest::Error::Io(error) => Self::Io(error),
            error => Self::Guest(error),
        }
    }
}
