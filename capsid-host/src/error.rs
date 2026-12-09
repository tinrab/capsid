use std::{io, num::TryFromIntError};

use capsid_core::{Categorized, Category, Failure, io_category};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),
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
            Self::Protocol(error) => error.category(),
            Self::Model(error) => error.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<TryFromIntError> for Error {
    fn from(error: TryFromIntError) -> Self {
        Self::internal("integer is out of range").with_source(error)
    }
}

impl From<capsid_core::thread::Panicked> for Error {
    fn from(error: capsid_core::thread::Panicked) -> Self {
        Self::internal(error.to_string())
    }
}

capsid_core::errno_conversion!(Error);
