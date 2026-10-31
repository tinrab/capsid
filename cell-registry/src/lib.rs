//! Bounded, anonymous, read-only OCI registry acquisition. No layer extraction.

mod image;
mod reference;
mod transport;

pub use image::{Metadata, ResolvedImage};
pub use reference::RegistryReference;
pub use transport::{Credentials, RegistryClient, RegistryOptions, RegistrySession};

/// Registry acquisition failures never contain response bodies, tokens, or URLs.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Unsupported or malformed input.
    #[error("invalid registry input: {0}")]
    Invalid(&'static str),
    /// Valid metadata selects an image outside the supported backend platform.
    #[error("unsupported image platform: {0}")]
    UnsupportedPlatform(&'static str),
    /// Declared or received content exceeded a configured limit.
    #[error("registry content exceeds {0}")]
    Limit(&'static str),
    /// TLS, connection, framing, or stream failure. Transport details stay private.
    #[error("registry transport failed")]
    Transport,
    /// The bounded acquisition or request deadline expired.
    #[error("registry acquisition deadline expired")]
    Timeout,
    /// Registry status, without untrusted response text or headers.
    #[error("registry returned HTTP {0}")]
    Status(u16),
    /// Descriptor, requested digest, or registry digest did not match exact bytes.
    #[error("registry content size or checksum mismatch")]
    Integrity,
    /// Owned local staging failed.
    #[error("registry staging: {0}")]
    Io(#[from] std::io::Error),
}

/// Result for the bounded acquisition interface.
pub type Result<T> = std::result::Result<T, Error>;
