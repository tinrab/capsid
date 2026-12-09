use std::{borrow::Cow, error::Error as StdError, io};

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use capsid_core::{Categorized, Category, ErrorReport};
use capsid_database::StoreError;
use capsid_model::{PendingReason, api::ErrorBody, placement::Blocked};
use capsid_protocol::{
    DigestError,
    image::{FailureCategory, ImageFailure},
    reason,
};
use capsid_runtime::ArtifactError;
use serde::{Serialize, Serializer};

use crate::{
    ImageError, Result,
    chain::{files_category, find, io_category},
};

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

    #[error("{}", capsid_model::api::NOT_LEADER)]
    NotLeader { leader: Option<String> },

    #[error(transparent)]
    Pending(#[from] PendingReason),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Io(io::Error),

    // A JSON body or message that does not parse; records read back from a
    // database fail as `StoreError::Json` instead.
    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Store(#[from] StoreError),

    #[error(transparent)]
    Image(#[from] ImageError),

    #[error(transparent)]
    Registry(#[from] capsid_registry::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Digest(#[from] DigestError),

    #[error(transparent)]
    Files(#[from] capsid_file::Error),

    #[error(transparent)]
    Raft(#[from] capsid_raft::Error),

    #[error(transparent)]
    Peer(#[from] capsid_p2p::Error),

    #[error(transparent)]
    Client(#[from] capsid_client::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Egress(capsid_egress::Error),

    #[error(transparent)]
    Runtime(capsid_runtime::Error),

    #[error(transparent)]
    Identity(capsid_identity::Error),
}

impl From<capsid_identity::Error> for Error {
    fn from(error: capsid_identity::Error) -> Self {
        match error {
            capsid_identity::Error::Io(error) => error.into(),
            error => Self::Identity(error),
        }
    }
}

impl From<capsid_runtime::Error> for Error {
    fn from(error: capsid_runtime::Error) -> Self {
        match error {
            capsid_runtime::Error::Io(error) => error.into(),
            capsid_runtime::Error::Pending(reason) => Self::Pending(reason),
            capsid_runtime::Error::Model(error) => Self::Model(error),
            capsid_runtime::Error::Protocol(error) => Self::Protocol(error),
            capsid_runtime::Error::Digest(error) => Self::Digest(error),
            capsid_runtime::Error::Host(error) => error.into(),
            capsid_runtime::Error::Artifact(error) => error.into(),
            error => Self::Runtime(error),
        }
    }
}

impl From<ArtifactError> for Error {
    fn from(error: ArtifactError) -> Self {
        Self::Image(error.into())
    }
}

impl From<capsid_egress::Error> for Error {
    fn from(error: capsid_egress::Error) -> Self {
        match error {
            capsid_egress::Error::Io(error) => error.into(),
            capsid_egress::Error::Client(error) => Self::Client(error),
            error => Self::Egress(error),
        }
    }
}

// An egress authority that `capsid` implements reports its failure to the
// gateway with the category it had here.
impl From<Error> for capsid_egress::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Io(error) => Self::Io(error),
            Error::Client(error) => Self::Client(error),
            Error::Egress(error) => error,
            error => Self::new(error.category(), error.to_string()).with_source(error),
        }
    }
}

impl From<capsid_host::Error> for Error {
    fn from(error: capsid_host::Error) -> Self {
        match error {
            capsid_host::Error::Io(error) => error.into(),
            capsid_host::Error::Model(error) => Self::Model(error),
            error => Self::Host(error),
        }
    }
}

impl From<capsid_image::Error> for Error {
    fn from(error: capsid_image::Error) -> Self {
        Self::Image(error.into())
    }
}

impl From<ImageFailure> for Error {
    fn from(failure: ImageFailure) -> Self {
        Self::Image(failure.into())
    }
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

    // Every failed authentication gets the same reply, so it does not tell a
    // caller whether a token exists, was revoked, or has expired.
    pub fn unauthenticated() -> Self {
        Self::new(Category::Unauthenticated, "invalid or expired token")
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

    pub fn not_leader(leader: Option<String>) -> Self {
        Self::NotLeader { leader }
    }

    // The replaced error is not kept as a source, so its message carries its
    // whole chain.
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

    pub fn context(self, message: impl Into<Cow<'static, str>>) -> Self {
        Self::Context {
            category: self.category(),
            message: message.into(),
            source: Box::new(self),
        }
    }

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            error => io::Error::new(error.category().io_kind(), error),
        }
    }

    pub fn is_not_found(&self) -> bool {
        self.category() == Category::NotFound
    }

    // Why the work this error holds back waits, with the workers that refused
    // it when placement did.
    pub fn blocked(&self) -> Blocked {
        Blocked::new(
            &reason::of(self),
            find::<StoreError>(self).and_then(StoreError::refusal),
        )
    }

    // A store failure that the next poll retries instead of failing the work
    // it was advancing.
    pub fn is_infrastructure(&self) -> bool {
        matches!(self, Self::Store(error) if error.is_infrastructure())
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Rejected { category, .. } | Self::Context { category, .. } => *category,
            Self::NotLeader { .. } | Self::Pending(_) => Category::Busy,
            Self::Model(error) => error.category(),
            Self::Io(error) => io_category(error),
            Self::Json(error) if error.is_io() => Category::Internal,
            Self::Json(_) => Category::InvalidInput,
            Self::Store(error) => error.category(),
            Self::Image(error) => error.category(),
            Self::Registry(error) => Category::from(error.category()),
            Self::Protocol(error) => error.category(),
            Self::Digest(_) => Category::InvalidInput,
            Self::Files(error) => files_category(error),
            Self::Raft(capsid_raft::Error::NotLeader { .. }) => Category::Busy,
            Self::Raft(_) | Self::Peer(_) => Category::Internal,
            Self::Client(error) => error.category(),
            Self::Host(error) => error.category(),
            Self::Egress(error) => error.category(),
            Self::Runtime(error) => error.category(),
            Self::Identity(error) => error.category(),
        }
    }

    pub fn status(&self) -> StatusCode {
        StatusCode::from_u16(self.category().status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    pub(crate) fn inner(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Rejected { .. } | Self::NotLeader { .. } => None,
            Self::Context { source, .. } => Some(source.as_ref()),
            Self::Pending(reason) => Some(reason),
            Self::Model(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Json(error) => Some(error),
            Self::Store(error) => Some(error),
            Self::Image(error) => Some(error.inner()),
            Self::Registry(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Digest(error) => Some(error),
            Self::Files(error) => Some(error),
            Self::Raft(error) => Some(error),
            Self::Peer(error) => Some(error),
            Self::Client(error) => Some(error),
            Self::Host(error) => Some(error),
            Self::Egress(error) => Some(error),
            Self::Runtime(error) => error.inner(),
            Self::Identity(error) => Some(error),
        }
    }

    pub fn failure(&self, fallback: FailureCategory) -> ImageFailure {
        if let Some(failure) = find::<ImageFailure>(self) {
            return failure.clone();
        }

        if let Some(registry) = find::<capsid_registry::Error>(self) {
            return match registry {
                capsid_registry::Error::Io(error) => ImageFailure::from_io(error, fallback),
                registry => ImageFailure::new(registry.category(), registry.report()),
            };
        }

        if let Some(image) = find::<capsid_image::Error>(self) {
            return ImageFailure::new(image.category(), image.report());
        }

        if let Self::Io(error) = self {
            return ImageFailure::from_io(error, fallback);
        }

        let category = match self.category() {
            Category::StorageFull => FailureCategory::ResourceLimit,
            Category::TimedOut => FailureCategory::DeadlineExceeded,
            _ => fallback,
        };
        ImageFailure::new(category, self.report())
    }

    pub fn response(status: StatusCode, bytes: &[u8]) -> Self {
        if status == StatusCode::MISDIRECTED_REQUEST {
            return Self::NotLeader { leader: None };
        }

        match serde_json::from_slice::<ErrorBody<'_>>(bytes) {
            Ok(body) => Self::new(body.category, body.error.into_owned()),
            Err(_) => Self::new(
                Category::from_status(status.as_u16()),
                String::from_utf8_lossy(bytes).into_owned(),
            ),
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
        if !error.get_ref().is_some_and(|inner| inner.is::<Self>()) {
            return Self::Io(error);
        }

        match error.into_inner().map(|inner| inner.downcast::<Self>()) {
            Some(Ok(error)) => *error,
            _ => Self::internal("wrapped error was lost"),
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error.into())
    }
}

impl From<std::num::TryFromIntError> for Error {
    fn from(error: std::num::TryFromIntError) -> Self {
        Self::internal("integer is out of range").with_source(error)
    }
}

impl From<uuid::Error> for Error {
    fn from(error: uuid::Error) -> Self {
        Self::internal("malformed identifier").with_source(error)
    }
}

impl From<hyper::http::Error> for Error {
    fn from(error: hyper::http::Error) -> Self {
        Self::internal("HTTP response construction failed").with_source(error)
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.status(), Json(self)).into_response()
    }
}

impl From<axum::Error> for Error {
    fn from(error: axum::Error) -> Self {
        Self::internal("HTTP body transfer failed").with_source(error)
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::internal("background task failed").with_source(error)
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}

// A delegated operation reports its failure to the client with the category
// it had in the host.
impl From<Error> for capsid_client::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Client(error) => error,
            error => Self::new(error.category(), error.to_string()).with_source(error),
        }
    }
}

impl Serialize for Error {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ErrorBody {
            error: self.report().to_string().into(),
            category: self.category(),
        }
        .serialize(serializer)
    }
}

impl From<capsid_core::UnknownName> for Error {
    fn from(error: capsid_core::UnknownName) -> Self {
        Self::Model(error.into())
    }
}

impl From<capsid_core::thread::Panicked> for Error {
    fn from(error: capsid_core::thread::Panicked) -> Self {
        Self::internal(error.to_string())
    }
}

impl From<capsid_core::range::OutOfRange> for Error {
    fn from(error: capsid_core::range::OutOfRange) -> Self {
        Self::invalid(error.to_string())
    }
}
