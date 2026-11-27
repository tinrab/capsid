use std::{borrow::Cow, error::Error as StdError, io};

use cell_model::{Category, PendingReason};
use cell_protocol::{
    ErrorReport,
    image::{FailureCategory, ImageFailure},
};
use serde::{Deserialize, Serialize, Serializer};

use crate::{image::ImageError, store::StoreError};

pub type Result<T, E = Error> = std::result::Result<T, E>;

const MAX_CHAIN_DEPTH: usize = 16;

pub(crate) const MISDIRECTED_REQUEST: u16 = 421;

pub fn io_category(error: &io::Error) -> Category {
    retained_category(error).unwrap_or_else(|| Category::from_io_kind(error.kind()))
}

pub(crate) fn retained_category(error: &(dyn StdError + 'static)) -> Option<Category> {
    chain(error).find_map(|error| {
        if let Some(store) = error.downcast_ref::<StoreError>() {
            return Some(store.category());
        }

        if let Some(model) = error.downcast_ref::<cell_model::Error>() {
            return Some(model.category());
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

    match error.downcast_ref::<Error>() {
        Some(error) => error.inner(),
        None => error.source(),
    }
}

fn files_category(error: &cell_files::Error) -> Category {
    match error {
        cell_files::Error::Io(error) => io_category(error),
        cell_files::Error::Json(_) | cell_files::Error::Nul(_) | cell_files::Error::Invalid(_) => {
            Category::InvalidInput
        }
        cell_files::Error::Source(_) => Category::Internal,
        cell_files::Error::Interrupted { source, .. } => files_category(source),
    }
}

pub(crate) fn find<'a, T: StdError + 'static>(
    error: &'a (dyn StdError + 'static),
) -> Option<&'a T> {
    chain(error).find_map(|error| error.downcast_ref::<T>())
}

pub(crate) fn leader<'a>(error: &'a (dyn StdError + 'static)) -> Option<Option<&'a str>> {
    chain(error).find_map(|error| {
        if let Some(Error::NotLeader { leader }) = error.downcast_ref::<Error>() {
            return Some(leader.as_deref());
        }

        if let Some(StoreError::NotLeader) = error.downcast_ref::<StoreError>() {
            return Some(None);
        }

        match error.downcast_ref::<cell_raft::Error>() {
            Some(cell_raft::Error::NotLeader { leader }) => Some(leader.as_deref()),
            _ => None,
        }
    })
}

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

    #[error("{}", crate::store::NOT_LEADER)]
    NotLeader { leader: Option<String> },

    #[error(transparent)]
    Pending(#[from] PendingReason),

    #[error(transparent)]
    Model(#[from] cell_model::Error),

    #[error(transparent)]
    Io(io::Error),

    #[error(transparent)]
    Store(#[from] StoreError),

    #[error(transparent)]
    Image(#[from] cell_image::Error),

    #[error(transparent)]
    PreparedImage(#[from] ImageError),

    #[error(transparent)]
    Failure(#[from] ImageFailure),

    #[error(transparent)]
    Registry(#[from] cell_registry::Error),

    #[error(transparent)]
    Protocol(#[from] cell_protocol::Error),

    #[error(transparent)]
    Digest(#[from] cell_protocol::DigestError),

    #[error(transparent)]
    Files(#[from] cell_files::Error),

    #[error(transparent)]
    Raft(#[from] cell_raft::Error),

    #[error(transparent)]
    Peer(#[from] cell_p2p::Error),

    #[error(transparent)]
    Docker(#[from] bollard::errors::Error),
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

    pub(crate) fn not_leader(leader: Option<String>) -> Self {
        Self::NotLeader { leader }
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

    pub fn context(self, message: impl Into<Cow<'static, str>>) -> Self {
        Self::Context {
            category: self.category(),
            message: message.into(),
            source: Box::new(self),
        }
    }

    pub fn is_not_found(&self) -> bool {
        self.category() == Category::NotFound
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Rejected { category, .. } | Self::Context { category, .. } => *category,
            Self::NotLeader { .. } | Self::Pending(_) => Category::Busy,
            Self::Model(error) => error.category(),
            Self::Io(error) => io_category(error),
            Self::Store(error) => error.category(),
            Self::Image(error) => Category::from_failure(error.category()),
            Self::PreparedImage(error) => error.category(),
            Self::Failure(failure) => Category::from_failure(failure.category),
            Self::Registry(error) => Category::from_failure(error.category()),
            Self::Protocol(cell_protocol::Error::Rejected) => Category::Internal,
            Self::Protocol(_) | Self::Digest(_) => Category::InvalidInput,
            Self::Files(error) => files_category(error),
            Self::Raft(cell_raft::Error::NotLeader { .. }) => Category::Busy,
            Self::Raft(_) | Self::Peer(_) => Category::Internal,
            Self::Docker(bollard::errors::Error::DockerResponseServerError {
                status_code, ..
            }) => match Category::from_status(*status_code) {
                Category::NotFound => Category::NotFound,
                Category::Conflict => Category::Conflict,
                _ => Category::Internal,
            },
            Self::Docker(_) => Category::Internal,
        }
    }

    fn inner(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Rejected { .. } | Self::NotLeader { .. } => None,
            Self::Context { source, .. } => Some(source.as_ref()),
            Self::Pending(reason) => Some(reason),
            Self::Model(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Store(error) => Some(error),
            Self::Image(error) => Some(error),
            Self::PreparedImage(error) => Some(error),
            Self::Failure(failure) => Some(failure),
            Self::Registry(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Digest(error) => Some(error),
            Self::Files(error) => Some(error),
            Self::Raft(error) => Some(error),
            Self::Peer(error) => Some(error),
            Self::Docker(error) => Some(error),
        }
    }

    pub(crate) fn failure(&self, fallback: FailureCategory) -> ImageFailure {
        if let Some(failure) = find::<ImageFailure>(self) {
            return failure.clone();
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

    pub fn response(status: u16, bytes: &[u8]) -> Self {
        if status == MISDIRECTED_REQUEST {
            return Self::NotLeader { leader: None };
        }

        match serde_json::from_slice::<Body>(bytes) {
            Ok(body) => Self::new(body.code, body.error),
            Err(_) => Self::new(
                Category::from_status(status),
                String::from_utf8_lossy(bytes).into_owned(),
            ),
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

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Io(error.into())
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

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Io(error) => error,
            error => io::Error::new(error.category().io_kind(), error),
        }
    }
}

impl From<StoreError> for io::Error {
    fn from(error: StoreError) -> Self {
        Error::from(error).into()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body<'a> {
    error: Cow<'a, str>,

    code: Category,
}

impl Serialize for Error {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Body {
            error: self.report().to_string().into(),
            code: self.category(),
        }
        .serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_wrapped_store_rejection_keeps_its_category() {
        let wrapped = io::Error::other(StoreError::Conflict("taken".into()));
        assert_eq!(io_category(&wrapped), Category::Conflict);
        let twice = io::Error::other(io::Error::other(StoreError::Busy("full")));
        assert_eq!(io_category(&twice), Category::Busy);
        let converted: io::Error = StoreError::QuotaExceeded("spent").into();
        assert_eq!(io_category(&converted), Category::QuotaExceeded);
        assert_eq!(
            io_category(&io::Error::other("unclassified")),
            Category::Internal
        );
    }

    #[test]
    fn test_an_error_survives_an_io_round_trip() {
        let quota: io::Error = Error::quota("spent").into();
        assert_eq!(io_category(&quota), Category::QuotaExceeded);
        let back = Error::from(quota);
        assert!(matches!(
            back,
            Error::Rejected {
                category: Category::QuotaExceeded,
                ..
            }
        ));
        let invalid: io::Error = Error::invalid("bad name").into();
        assert_eq!(invalid.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(io_category(&invalid).status(), 400);
    }

    #[test]
    fn test_a_response_body_round_trips() -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(&Error::conflict("taken"))?;
        let error = Error::response(503, &bytes);
        assert_eq!(error.category(), Category::Conflict);
        assert_eq!(error.report().to_string(), "taken");
        let text = Error::response(404, b"plain text");
        assert_eq!(text.category(), Category::NotFound);
        Ok(())
    }

    #[test]
    fn test_a_response_body_reports_the_whole_chain() -> Result<(), serde_json::Error> {
        let error = Error::internal("outer")
            .with_source(io::Error::other(StoreError::Conflict("taken".into())));
        assert_eq!(error.to_string(), "outer");
        let body = Error::response(500, &serde_json::to_vec(&error)?);
        assert_eq!(body.to_string(), "outer: taken");
        Ok(())
    }
}
