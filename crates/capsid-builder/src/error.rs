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
}

pub(crate) type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!(pub(crate));

    pub(crate) fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Json(_) => Category::InvalidInput,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
