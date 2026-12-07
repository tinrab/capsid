use std::io;

pub(crate) type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),

    #[error("guest API request failed")]
    Guest(#[from] reqwest::Error),

    #[error("guest API answered {status}: {message}")]
    Refused { status: u16, message: String },

    #[error("{0}")]
    Invalid(&'static str),

    #[error("the script executor stopped")]
    Stopped,
}
