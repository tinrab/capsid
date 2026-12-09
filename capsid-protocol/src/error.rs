use std::result;

use capsid_core::{Categorized, Category, Failure, range::OutOfRange};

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

    #[error(transparent)]
    OutOfRange(#[from] OutOfRange),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Digest(_) | Self::BootEncoding(_) | Self::Json(_) | Self::OutOfRange(_) => {
                Category::InvalidInput
            }
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

pub type Result<T, E = Error> = result::Result<T, E>;
