use std::{io, result};

use aws_lc_rs::error::{KeyRejected, Unspecified};
use capsid_core::{Categorized, Category, Failure, io_category};
use rustls::{
    pki_types::{InvalidDnsNameError, pem},
    server::VerifierBuilderError,
};
use time::error::ComponentRange;

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    // Identity encodes tokens and reads its own credential files, so JSON
    // that fails here is never the caller's input.
    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error("a peer certificate digest must have 64 lowercase hexadecimal digits")]
    Digest(#[source] capsid_protocol::DigestError),

    #[error("issuing a certificate failed")]
    Issue(#[from] rcgen::Error),

    #[error("the TLS configuration was refused")]
    Tls(#[from] rustls::Error),

    #[error("PEM data does not parse")]
    Pem(#[from] pem::Error),

    #[error("building the client certificate verifier failed")]
    Verifier(#[from] VerifierBuilderError),

    #[error("the certificate validity period is out of range")]
    Validity(#[from] ComponentRange),

    #[error("the key material was refused")]
    Rejected(#[from] KeyRejected),

    #[error("a cryptographic operation failed")]
    Crypto(#[from] Unspecified),

    #[error("the server name is not a valid DNS name")]
    ServerName(#[from] InvalidDnsNameError),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Host(error) => error.category(),
            Self::Digest(_) => Category::InvalidInput,
            Self::Json(_)
            | Self::Issue(_)
            | Self::Tls(_)
            | Self::Pem(_)
            | Self::Verifier(_)
            | Self::Validity(_)
            | Self::Rejected(_)
            | Self::Crypto(_)
            | Self::ServerName(_) => Category::Internal,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<capsid_host::Error> for Error {
    fn from(error: capsid_host::Error) -> Self {
        match error {
            capsid_host::Error::Io(error) => Self::Io(error),
            error => Self::Host(error),
        }
    }
}

capsid_core::errno_conversion!(Error);
