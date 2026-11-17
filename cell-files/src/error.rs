use std::{ffi::NulError, io};

use cell_protocol::ErrorReport;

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

impl Error {
    pub fn kind(&self) -> io::ErrorKind {
        match self {
            Self::Io(error) => error.kind(),
            Self::Json(_) | Self::Nul(_) | Self::Invalid(_) => io::ErrorKind::InvalidData,
            Self::Source(_) => io::ErrorKind::Other,
            Self::Interrupted { source, .. } => source.kind(),
        }
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Io(error) => error,
            error => io::Error::new(error.kind(), error),
        }
    }
}
