use std::{io, result};

use capsid_core::{Categorized, Category, Failure, io_category};

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Client(#[from] capsid_client::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    History(#[from] capsid_history::Error),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Client(error) => error.category(),
            Self::Model(error) => error.category(),
            Self::History(error) => error.category(),
        }
    }
}

capsid_core::failure_conversions!(Error);

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
