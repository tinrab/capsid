mod image;
mod reference;
mod transport;

pub use image::{Metadata, ResolvedImage};
pub use reference::RegistryReference;
pub use transport::{Credentials, RegistryClient, RegistryOptions, RegistrySession};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid registry input: {0}")]
    Invalid(&'static str),

    #[error("unsupported image platform: {0}")]
    UnsupportedPlatform(&'static str),

    #[error("registry content exceeds {0}")]
    Limit(&'static str),

    #[error("registry transport failed")]
    Transport,

    #[error("registry acquisition deadline expired")]
    Timeout,

    #[error("registry returned HTTP {0}")]
    Status(u16),

    #[error("registry content size or checksum mismatch")]
    Integrity,

    #[error("registry staging: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
