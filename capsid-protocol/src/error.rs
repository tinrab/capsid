use std::result;

use capsid_core::{Categorized, Category, Failure};

use crate::digest::DigestError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("invalid digest")]
    Digest(#[from] DigestError),

    #[error("invalid boot configuration encoding")]
    BootEncoding(#[from] base64::DecodeError),

    #[error("invalid protocol JSON")]
    Json(#[from] serde_json::Error),
}

impl Error {
    capsid_core::failure_constructors!(no Io);

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Digest(_) | Self::BootEncoding(_) | Self::Json(_) => Category::InvalidInput,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

capsid_core::failure_conversions!(Error);

pub type Result<T, E = Error> = result::Result<T, E>;
