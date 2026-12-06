use std::{borrow::Cow, error::Error as StdError, io};

use capsid_model::Category;
use capsid_protocol::ErrorReport as _;

pub type Result<T, E = Error> = std::result::Result<T, E>;

const MAX_CHAIN_DEPTH: usize = 16;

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
    Io(io::Error),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Client(#[from] capsid_client::Error),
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

    pub fn busy(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::Busy, message)
    }

    pub fn quota(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::QuotaExceeded, message)
    }

    pub fn denied(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Category::PermissionDenied, message)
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
            Self::Io(error) => io_category(error),
            Self::Model(error) => error.category(),
            Self::Protocol(error) => Category::from_protocol(error),
            Self::Host(error) => error.category(),
            Self::Client(error) => error.category(),
        }
    }

    pub fn inner(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Rejected { .. } => None,
            Self::Context { source, .. } => Some(source.as_ref()),
            Self::Io(error) => Some(error),
            Self::Model(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Host(error) => Some(error),
            Self::Client(error) => Some(error),
        }
    }
}

pub fn io_category(error: &io::Error) -> Category {
    retained_category(error).unwrap_or_else(|| Category::from_io_kind(error.kind()))
}

// The category an error chain carries, found through the error types this
// crate knows; plain I/O errors carry none.
pub fn retained_category(error: &(dyn StdError + 'static)) -> Option<Category> {
    chain(error).find_map(|error| {
        if let Some(model) = error.downcast_ref::<capsid_model::Error>() {
            return Some(model.category());
        }

        if let Some(host) = error.downcast_ref::<capsid_host::Error>() {
            return match host {
                capsid_host::Error::Io(_) => None,
                host => Some(host.category()),
            };
        }

        if let Some(client) = error.downcast_ref::<capsid_client::Error>() {
            return match client {
                capsid_client::Error::Io(_)
                | capsid_client::Error::Host(capsid_host::Error::Io(_)) => None,
                client => Some(client.category()),
            };
        }

        match error.downcast_ref::<Error>()? {
            Error::Io(_) => None,
            error => Some(error.category()),
        }
    })
}

fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&error| next(error)).take(MAX_CHAIN_DEPTH)
}

fn next<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a (dyn StdError + 'static)> {
    if let Some(io) = error.downcast_ref::<io::Error>() {
        return io.get_ref().map(|inner| inner as &(dyn StdError + 'static));
    }

    if let Some(capsid_host::Error::Io(io)) = error.downcast_ref::<capsid_host::Error>() {
        return Some(io);
    }

    if let Some(capsid_client::Error::Host(host)) = error.downcast_ref::<capsid_client::Error>() {
        return Some(host);
    }

    match error.downcast_ref::<Error>() {
        Some(error) => error.inner(),
        None => error.source(),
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

impl From<std::num::TryFromIntError> for Error {
    fn from(error: std::num::TryFromIntError) -> Self {
        Self::internal("integer is out of range").with_source(error)
    }
}

impl From<hyper::http::Error> for Error {
    fn from(error: hyper::http::Error) -> Self {
        Self::internal("HTTP response construction failed").with_source(error)
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::internal("background task failed").with_source(error)
    }
}
