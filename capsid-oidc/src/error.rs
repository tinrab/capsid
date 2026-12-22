use std::result;

use aws_lc_rs::error::Unspecified;
use capsid_core::{Categorized, Category, Failure};

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("the provider's roots do not parse")]
    Roots(#[source] reqwest::Error),

    #[error("the HTTP client for the provider could not be built")]
    Client(#[source] reqwest::Error),

    #[error("the provider could not be reached")]
    Request(#[source] reqwest::Error),

    #[error("the provider's reply does not parse")]
    Reply(#[source] serde_json::Error),

    #[error("a cryptographic operation failed")]
    Crypto(#[from] Unspecified),
}

impl Error {
    capsid_core::failure_constructors!(no Io);

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Request(_) | Self::Reply(_) => Category::Busy,
            Self::Client(_) | Self::Crypto(_) => Category::Internal,
            Self::Roots(_) => Category::InvalidInput,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
