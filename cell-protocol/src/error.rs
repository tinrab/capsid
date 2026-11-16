use std::io;

use crate::digest::DigestError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),

    #[error("invalid digest: {0}")]
    Digest(#[from] DigestError),

    #[error("invalid boot configuration encoding: {0}")]
    BootEncoding(#[from] base64::DecodeError),

    #[error("invalid protocol JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("guest rejected the forwarding handshake")]
    Rejected,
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
