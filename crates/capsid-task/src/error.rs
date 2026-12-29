use std::result;

use capsid_core::{Categorized, Category, Failure};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),
}

pub type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!(no Io);

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
