use std::{borrow::Cow, error::Error as StdError, io};

use capsid_model::{Category, PendingReason};
use capsid_protocol::ErrorReport as _;

use crate::artifact::ArtifactError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{message}")]
    Rejected {
        category: Category,
        message: Cow<'static, str>,
    },

    #[error("{message}")]
    Context {
        category: Category,
        message: Cow<'static, str>,
        source: Box<dyn StdError + Send + Sync>,
    },

    #[error(transparent)]
    Pending(#[from] PendingReason),

    #[error(transparent)]
    Io(io::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Digest(#[from] capsid_protocol::DigestError),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Artifact(#[from] ArtifactError),

    #[error(transparent)]
    Docker(#[from] bollard::errors::Error),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),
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

    pub fn conflict(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Conflict, message)
    }

    pub fn not_found(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::NotFound, message)
    }

    pub fn unsupported(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Unsupported, message)
    }

    pub fn timed_out(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::TimedOut, message)
    }

    pub fn internal(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Internal, message)
    }

    pub fn with_source(self, source: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        let source = source.into();
        match self {
            Self::Rejected { category, message } => Self::Context {
                category,
                message,
                source,
            },
            error => Self::Context {
                category: error.category(),
                message: error.report().to_string().into(),
                source,
            },
        }
    }

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            error => io::Error::new(error.category().io_kind(), error),
        }
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Rejected { category, .. } | Self::Context { category, .. } => *category,
            Self::Pending(_) => Category::Busy,
            Self::Io(error) => Category::from_io_kind(error.kind()),
            Self::Model(error) => error.category(),
            Self::Protocol(error) => Category::from_protocol(error),
            Self::Digest(_) => Category::InvalidInput,
            Self::Host(error) => error.category(),
            Self::Artifact(error) => error.category(),
            Self::Docker(bollard::errors::Error::DockerResponseServerError {
                status_code, ..
            }) => match Category::from_status(*status_code) {
                Category::NotFound => Category::NotFound,
                Category::Conflict => Category::Conflict,
                _ => Category::Internal,
            },
            Self::Docker(_) => Category::Internal,
            Self::Image(capsid_image::Error::Io(error)) => Category::from_io_kind(error.kind()),
            Self::Image(error) => Category::from_failure(error.category()),
        }
    }

    pub fn inner(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Rejected { .. } => None,
            Self::Context { source, .. } => Some(source.as_ref()),
            Self::Pending(reason) => Some(reason),
            Self::Io(error) => Some(error),
            Self::Model(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Digest(error) => Some(error),
            Self::Host(error) => Some(error),
            Self::Artifact(error) => Some(error),
            Self::Docker(error) => Some(error),
            Self::Image(error) => Some(error),
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        if !error.get_ref().is_some_and(|inner| inner.is::<Self>()) {
            return Self::Io(error);
        }

        match error.into_inner().map(|inner| inner.downcast::<Self>()) {
            Some(Ok(error)) => *error,
            _ => Self::internal("wrapped error was lost"),
        }
    }
}

impl From<capsid_host::Error> for Error {
    fn from(error: capsid_host::Error) -> Self {
        match error {
            capsid_host::Error::Io(error) => error.into(),
            error => Self::Host(error),
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Io(error.into())
    }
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
