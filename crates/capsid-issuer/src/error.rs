use std::{io, result};

use capsid_core::{Categorized, Category, Failure};

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("could not connect to the database")]
    Connect(#[source] io::Error),

    #[error("the database refused the request")]
    Postgres(#[source] tokio_postgres::Error),
}

impl Error {
    capsid_core::failure_constructors!(no Io);

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Connect(error) => capsid_core::io_category(error),
            Self::Postgres(_) => Category::Internal,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
