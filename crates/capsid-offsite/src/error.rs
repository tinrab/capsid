use std::{io, result};

use aws_lc_rs::error::Unspecified;
use capsid_core::{Categorized, Category, Failure};

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("the bucket's roots do not parse")]
    Roots(#[source] reqwest::Error),

    #[error("the HTTP client for the bucket could not be built")]
    Client(#[source] reqwest::Error),

    #[error("the bucket could not be reached")]
    Request(#[source] reqwest::Error),

    // `code` is what S3 calls it.
    #[error("the bucket refused to {action}: HTTP {status}{code}")]
    Refused {
        action: &'static str,

        status: u16,

        code: String,
    },

    #[error("a seal could not be made or opened")]
    Cipher(#[source] Unspecified),

    #[error("an object in the bucket does not parse")]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Io(#[from] io::Error),
}

capsid_core::wrapped_errors!(Error {
    Host(capsid_host)
});

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Request(_) => Category::Busy,
            Self::Refused { status, .. } => match status {
                401 | 403 => Category::PermissionDenied,
                404 => Category::NotFound,
                400..=499 => Category::InvalidInput,
                _ => Category::Busy,
            },
            Self::Client(_) | Self::Cipher(_) | Self::Json(_) => Category::Internal,
            Self::Roots(_) => Category::InvalidInput,
            Self::Host(error) => error.category(),
            Self::Model(error) => error.category(),
            Self::Io(error) => capsid_core::io_category(error),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
