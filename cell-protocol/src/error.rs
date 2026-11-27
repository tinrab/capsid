use std::io;

use crate::digest::DigestError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),

    #[error("invalid digest")]
    Digest(#[from] DigestError),

    #[error("invalid boot configuration encoding")]
    BootEncoding(#[from] base64::DecodeError),

    #[error("invalid protocol JSON")]
    Json(#[from] serde_json::Error),

    #[error("guest rejected the forwarding handshake")]
    Rejected,

    #[error("invalid frame length")]
    FrameLength,

    #[error("frame exceeds protocol limit")]
    FrameSize,

    #[error("input exceeds {max} bytes")]
    InputSize { max: u64 },

    #[error("oversized TCP data frame")]
    DataFrameSize,

    #[error("invalid TCP completion receipt")]
    Receipt,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        let kind = match error {
            Error::Rejected => io::ErrorKind::ConnectionRefused,
            _ => io::ErrorKind::InvalidInput,
        };
        io::Error::new(kind, error)
    }
}
