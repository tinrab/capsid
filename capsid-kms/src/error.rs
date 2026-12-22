use std::result;

use aws_lc_rs::error::{KeyRejected, Unspecified};
use capsid_core::{Categorized, Category, Failure};

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("the key material was refused")]
    Rejected(#[from] KeyRejected),

    #[error("a cryptographic operation failed")]
    Crypto(#[from] Unspecified),
}

impl Error {
    capsid_core::failure_constructors!(no Io);

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Rejected(_) | Self::Crypto(_) => Category::Internal,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
