use std::{ffi::NulError, io, result};

use capsid_core::{Categorized, Category, Failure};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error("copy JSON")]
    Json(#[from] serde_json::Error),

    #[error("copy path contains a null byte")]
    Nul(#[from] NulError),

    // The entry's failure is the source; a failure to finish the new
    // directories afterwards stays in its own field.
    #[error(
        "copy publication stopped at entry {index}; earlier entries may have changed{}",
        if directories.is_some() { "; directory metadata also failed" } else { "" }
    )]
    Interrupted {
        index: usize,

        source: Box<Self>,

        directories: Option<Box<Self>>,
    },
}

pub type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => capsid_core::io_category(error),
            Self::Json(_) | Self::Nul(_) => Category::InvalidInput,
            Self::Interrupted { source, .. } => source.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

capsid_core::errno_conversion!(Error);
