use std::{error::Error as StdError, io};

use cell_protocol::ErrorReport;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Rejected(&'static str),

    #[error("{0}")]
    Failed(String),

    #[error("{0} lock poisoned")]
    Poisoned(&'static str),

    #[error("{0} timed out")]
    TimedOut(&'static str),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Protocol(#[from] cell_protocol::Error),

    #[error("invalid guest JSON")]
    Json(#[from] serde_json::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub const MAX_DIAGNOSTIC_CHARS: usize = 256;

impl Error {
    pub fn diagnostic(&self) -> String {
        diagnostic(self)
    }
}

pub fn diagnostic(error: &(impl StdError + ?Sized)) -> String {
    error
        .report()
        .to_string()
        .chars()
        .take(MAX_DIAGNOSTIC_CHARS)
        .collect()
}

impl From<nix::errno::Errno> for Error {
    fn from(error: nix::errno::Errno) -> Self {
        Self::Io(error.into())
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
            Error::TimedOut(_) => io::Error::new(io::ErrorKind::TimedOut, error),
            Error::Rejected(_) | Error::Protocol(_) | Error::Json(_) => {
                io::Error::new(io::ErrorKind::InvalidInput, error)
            }
            error => io::Error::other(error),
        }
    }
}
