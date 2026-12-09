use std::{borrow::Cow, error::Error as StdError, io};

use capsid_core::ErrorReport;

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

    #[error("{0} timed out")]
    TimedOut(&'static str),

    #[error("{0} service stopped unexpectedly")]
    Stopped(&'static str),

    // The host's own message for a call it refused.
    #[error("{0}")]
    Rejected(String),

    #[error("{message}")]
    Context {
        message: Cow<'static, str>,

        source: Box<dyn StdError + Send + Sync>,
    },

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error("invalid guest JSON")]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Files(#[from] capsid_file::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

const MAX_DIAGNOSTIC_CHARS: usize = 256;

impl Error {
    pub fn context(
        message: impl Into<Cow<'static, str>>,
        source: impl Into<Box<dyn StdError + Send + Sync>>,
    ) -> Self {
        Self::Context {
            message: message.into(),
            source: source.into(),
        }
    }
}

pub fn diagnostic(error: &(impl StdError + ?Sized)) -> String {
    error.report().truncated(MAX_DIAGNOSTIC_CHARS)
}

// Text the guest sends to the host, bounded like a diagnostic.
pub fn bounded(text: &str) -> String {
    capsid_core::truncate(text, MAX_DIAGNOSTIC_CHARS)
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

impl From<capsid_core::thread::Panicked> for Error {
    fn from(error: capsid_core::thread::Panicked) -> Self {
        Self::Io(error.into())
    }
}
