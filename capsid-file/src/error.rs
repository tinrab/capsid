use std::{ffi::NulError, io};

use capsid_protocol::ErrorReport;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("copy I/O")]
    Io(#[from] io::Error),

    #[error("copy JSON")]
    Json(#[from] serde_json::Error),

    #[error("copy path contains a null byte")]
    Nul(#[from] NulError),

    #[error("{0}")]
    Invalid(&'static str),

    #[error("copy source failed: {0}")]
    Source(String),

    #[error(
        "copy publication stopped at entry {index}; earlier entries may have changed{}",
        directories.as_ref().map(|error| format!("; directory metadata also failed: {}", error.report())).unwrap_or_default()
    )]
    Interrupted {
        index: usize,

        source: Box<Error>,

        directories: Option<Box<Error>>,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}
