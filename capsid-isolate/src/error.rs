use std::{io, result};

use capsid_core::{Categorized, Category, Failure, io_category};

pub(crate) type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error("guest API request failed")]
    Guest(#[from] reqwest::Error),
}

impl Error {
    capsid_core::failure_constructors!(pub(crate));

    pub(crate) fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Guest(error) => error.status().map_or(Category::Internal, |status| {
                Category::from_status(status.as_u16())
            }),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
