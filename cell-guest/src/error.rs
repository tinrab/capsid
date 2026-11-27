use std::{error::Error as StdError, io, path::PathBuf, sync::Arc};

use cell_protocol::ErrorReport;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),

    #[error("{0}")]
    NotFound(&'static str),

    #[error("{0}")]
    Conflict(&'static str),

    #[error("{0}")]
    Corrupt(&'static str),

    #[error("{0}")]
    Internal(&'static str),

    #[error("{0} lock poisoned")]
    Poisoned(&'static str),

    #[error("{0} timed out")]
    TimedOut(&'static str),

    #[error("{0} service stopped unexpectedly")]
    Stopped(&'static str),

    #[error("volume unmount at {}", target.display())]
    Unmount {
        target: PathBuf,

        source: nix::errno::Errno,
    },

    #[error("volume mounting failed")]
    Mount(#[source] Arc<Error>),

    #[error("exec launch failed")]
    ExecLaunch(#[source] Box<Error>),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Protocol(#[from] cell_protocol::Error),

    #[error("invalid guest JSON")]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Files(#[from] cell_files::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub const MAX_DIAGNOSTIC_CHARS: usize = 256;

impl Error {
    pub fn diagnostic(&self) -> String {
        diagnostic(self)
    }
}

pub fn diagnostic(error: &(impl StdError + ?Sized)) -> String {
    error.report().truncated(MAX_DIAGNOSTIC_CHARS)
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
