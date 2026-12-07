use std::{borrow::Cow, io};

use capsid_host::Categorized;
use capsid_model::Category;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{message}")]
    Rejected {
        category: Category,
        message: Cow<'static, str>,
    },

    #[error(transparent)]
    Io(io::Error),

    #[error(transparent)]
    Host(#[from] capsid_host::Error),

    #[error("invalid credential file")]
    Credential(#[source] serde_json::Error),

    #[error("a peer certificate digest has 64 lowercase hexadecimal digits")]
    Digest(#[source] capsid_protocol::DigestError),

    #[error("certificate")]
    Issue(#[from] rcgen::Error),

    #[error("TLS configuration")]
    Tls(#[from] rustls::Error),

    #[error("PEM")]
    Pem(#[from] rustls::pki_types::pem::Error),

    #[error("client verifier")]
    Verifier(#[from] rustls::server::VerifierBuilderError),

    #[error("certificate validity")]
    Validity(#[from] time::error::ComponentRange),

    #[error("invalid certificate request or proof of private key possession")]
    Request,

    #[error("server name")]
    ServerName(#[from] rustls::pki_types::InvalidDnsNameError),

    #[error("{0}")]
    Invalid(&'static str),

    #[error("{0}")]
    Signing(&'static str),

    #[error("token encoding")]
    Encoding(#[source] serde_json::Error),

    #[error("noncanonical {0} grant")]
    Noncanonical(&'static str),
}

impl Error {
    pub fn new(category: Category, message: impl Into<Cow<'static, str>>) -> Self {
        Self::Rejected {
            category,
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::InvalidInput, message)
    }

    pub fn denied(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::PermissionDenied, message)
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Rejected { category, .. } => *category,
            Self::Io(error) => Category::from_io_kind(error.kind()),
            Self::Host(error) => error.category(),
            Self::Credential(_) | Self::Digest(_) | Self::Request => Category::InvalidInput,
            Self::Invalid(_) | Self::Noncanonical(_) => Category::PermissionDenied,
            Self::Issue(_)
            | Self::Tls(_)
            | Self::Pem(_)
            | Self::Verifier(_)
            | Self::Validity(_)
            | Self::ServerName(_)
            | Self::Signing(_)
            | Self::Encoding(_) => Category::Internal,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}
