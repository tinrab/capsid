use std::{io, result};

use capsid_core::{Categorized, Category, Failure, category_of, io_category, thread::Panicked};
use nix::errno::Errno;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Files(#[from] capsid_file::Error),
}

pub type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Json(_) => Category::InvalidInput,
            Self::Protocol(error) => error.category(),
            // A copy failure that wraps no I/O error is bad input from a peer.
            Self::Files(error) => category_of(error).unwrap_or(Category::InvalidInput),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<Errno> for Error {
    fn from(error: Errno) -> Self {
        Self::Io(error.into())
    }
}

capsid_core::errno_conversion!(Error);

impl From<Panicked> for Error {
    fn from(error: Panicked) -> Self {
        Self::Io(error.into())
    }
}
