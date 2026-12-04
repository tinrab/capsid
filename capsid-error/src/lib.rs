use std::{borrow::Cow, error::Error as StdError, io, path::PathBuf};

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use capsid_database::StoreError;
use capsid_host::Categorized;
use capsid_model::{Category, PendingReason, Runtime, api::ErrorBody};
use capsid_protocol::{
    DigestError, ErrorReport,
    image::{FailureCategory, ImageFailure},
};
use capsid_runtime::ArtifactError;
use serde::{Serialize, Serializer};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("{path}")]
    Io { path: PathBuf, source: io::Error },

    #[error("prepared image artifact path must equal its content identity")]
    Uncached,

    #[error("prepared image manifest exceeds 64 KiB")]
    TooLarge,

    #[error("prepared image manifest content ID does not match")]
    ManifestDigest,

    #[error("unsupported prepared image manifest, architecture, runtime, or Firecracker version")]
    Unsupported,

    #[error("unsupported container manifest or architecture")]
    UnsupportedContainer,

    #[error("prepared image has an empty application executable")]
    EmptyExecutable,

    #[error("the prepared image is for the {0} runtime")]
    Runtime(Runtime),

    #[error("invalid prepared image manifest")]
    Json(#[from] serde_json::Error),

    #[error("invalid prepared image digest")]
    Digest(#[from] DigestError),

    #[error("invalid prepared image process")]
    Protocol(#[from] capsid_protocol::Error),

    #[error("invalid prepared image process")]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Artifact(#[from] ArtifactError),

    #[error(transparent)]
    Archive(#[from] capsid_image::Error),

    #[error(transparent)]
    Failure(#[from] ImageFailure),
}

impl ImageError {
    pub fn category(&self) -> Category {
        match self {
            Self::Io { source, .. } | Self::Artifact(ArtifactError::Io { source, .. }) => {
                io_category(source)
            }
            Self::Model(error) => error.category(),
            Self::Archive(error) => Category::from_failure(error.category()),
            Self::Failure(failure) => Category::from_failure(failure.category),
            _ => Category::InvalidInput,
        }
    }

    // The wrapped error of a transparent variant, so error chains reach it.
    pub fn inner(&self) -> &(dyn StdError + 'static) {
        match self {
            Self::Artifact(error) => error,
            Self::Archive(error) => error,
            Self::Failure(failure) => failure,
            error => error,
        }
    }
}

const MAX_CHAIN_DEPTH: usize = 16;

pub const MISDIRECTED_REQUEST: u16 = 421;

pub fn io_category(error: &io::Error) -> Category {
    retained_category(error).unwrap_or_else(|| Category::from_io_kind(error.kind()))
}

pub fn retained_category(error: &(dyn StdError + 'static)) -> Option<Category> {
    chain(error).find_map(|error| {
        if let Some(store) = error.downcast_ref::<StoreError>() {
            return Some(store.category());
        }

        if let Some(model) = error.downcast_ref::<capsid_model::Error>() {
            return Some(model.category());
        }

        if let Some(host) = error.downcast_ref::<capsid_host::Error>() {
            return match host {
                capsid_host::Error::Io(_) => None,
                host => Some(host.category()),
            };
        }

        if let Some(runtime) = error.downcast_ref::<capsid_runtime::Error>() {
            return match runtime {
                capsid_runtime::Error::Io(_) => None,
                runtime => Some(runtime.category()),
            };
        }

        if let Some(identity) = error.downcast_ref::<capsid_identity::Error>() {
            return match identity {
                capsid_identity::Error::Io(_) => None,
                identity => Some(identity.category()),
            };
        }

        if let Some(egress) = error.downcast_ref::<capsid_egress::Error>() {
            return match egress {
                capsid_egress::Error::Io(_) => None,
                egress => Some(egress.category()),
            };
        }

        if let Some(client) = error.downcast_ref::<capsid_client::Error>() {
            return match client {
                capsid_client::Error::Io(_) => None,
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

    if let Some(capsid_identity::Error::Io(io)) = error.downcast_ref::<capsid_identity::Error>() {
        return Some(io);
    }

    if let Some(egress) = error.downcast_ref::<capsid_egress::Error>() {
        return egress.inner();
    }

    if let Some(runtime) = error.downcast_ref::<capsid_runtime::Error>() {
        return runtime.inner();
    }

    match error.downcast_ref::<Error>() {
        Some(error) => error.inner(),
        None => error.source(),
    }
}

fn files_category(error: &capsid_file::Error) -> Category {
    match error {
        capsid_file::Error::Io(error) => io_category(error),
        capsid_file::Error::Json(_)
        | capsid_file::Error::Nul(_)
        | capsid_file::Error::Invalid(_) => Category::InvalidInput,
        capsid_file::Error::Source(_) => Category::Internal,
        capsid_file::Error::Interrupted { source, .. } => files_category(source),
    }
}

pub fn find<'a, T: StdError + 'static>(error: &'a (dyn StdError + 'static)) -> Option<&'a T> {
    chain(error).find_map(|error| error.downcast_ref::<T>())
}

pub fn leader<'a>(error: &'a (dyn StdError + 'static)) -> Option<Option<&'a str>> {
    chain(error).find_map(|error| {
        if let Some(Error::NotLeader { leader }) = error.downcast_ref::<Error>() {
            return Some(leader.as_deref());
        }

        if let Some(StoreError::NotLeader) = error.downcast_ref::<StoreError>() {
            return Some(None);
        }

        if let Some(capsid_client::Error::NotLeader) = error.downcast_ref::<capsid_client::Error>()
        {
            return Some(None);
        }

        match error.downcast_ref::<capsid_raft::Error>() {
            Some(capsid_raft::Error::NotLeader { leader }) => Some(leader.as_deref()),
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

    #[error("{}", capsid_model::api::NOT_LEADER)]
    NotLeader { leader: Option<String> },

    #[error(transparent)]
    Pending(#[from] PendingReason),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Io(io::Error),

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
            error => Self::new(error.category(), error.report().to_string()).with_source(error),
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

    pub fn category(&self) -> Category {
        match self {
            Self::Rejected { category, .. } | Self::Context { category, .. } => *category,
            Self::NotLeader { .. } | Self::Pending(_) => Category::Busy,
            Self::Model(error) => error.category(),
            Self::Io(error) => io_category(error),
            Self::Store(error) => error.category(),
            Self::Image(error) => error.category(),
            Self::Registry(error) => Category::from_failure(error.category()),
            Self::Protocol(capsid_protocol::Error::Rejected) => Category::Internal,
            Self::Protocol(_) | Self::Digest(_) => Category::InvalidInput,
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

    fn inner(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Rejected { .. } | Self::NotLeader { .. } => None,
            Self::Context { source, .. } => Some(source.as_ref()),
            Self::Pending(reason) => Some(reason),
            Self::Model(error) => Some(error),
            Self::Io(error) => Some(error),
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

        match serde_json::from_slice::<ErrorBody<'_>>(bytes) {
            Ok(body) => Self::new(body.code, body.error.into_owned()),
            Err(_) => Self::new(
                Category::from_status(status),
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

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.category().status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self)).into_response()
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
            code: self.category(),
        }
        .serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Result<T = (), E = Box<dyn StdError>> = std::result::Result<T, E>;

    #[test]
    fn test_a_wrapped_store_rejection_keeps_its_category() {
        let wrapped = io::Error::other(StoreError::conflict("taken"));
        assert_eq!(io_category(&wrapped), Category::Conflict);
        let twice = io::Error::other(io::Error::other(StoreError::busy("full")));
        assert_eq!(io_category(&twice), Category::Busy);
        let converted = StoreError::quota_exceeded("spent").into_io();
        assert_eq!(io_category(&converted), Category::QuotaExceeded);
        assert_eq!(
            io_category(&io::Error::other("unclassified")),
            Category::Internal
        );
    }

    #[test]
    fn test_a_wrapped_client_error_keeps_its_category() {
        let wrapped = io::Error::other(capsid_client::Error::new(Category::Conflict, "taken"));
        assert_eq!(io_category(&wrapped), Category::Conflict);
        let moved = Error::from(capsid_client::Error::NotLeader);
        assert_eq!(moved.category(), Category::Busy);
        assert_eq!(leader(&moved), Some(None));
    }

    #[test]
    fn test_a_wrapped_host_error_keeps_its_category() {
        let wrapped = capsid_host::Error::denied("not owned").into_io();
        assert_eq!(io_category(&wrapped), Category::PermissionDenied);
        let moved = Error::from(capsid_host::Error::timed_out("drain timed out"));
        assert_eq!(moved.category(), Category::TimedOut);
        let io = Error::from(capsid_host::Error::from(io::Error::from(
            io::ErrorKind::NotFound,
        )));
        assert!(matches!(io, Error::Io(_)));
    }

    #[test]
    fn test_a_wrapped_identity_error_keeps_its_category() {
        let wrapped = io::Error::other(capsid_identity::Error::Noncanonical("ingress"));
        assert_eq!(io_category(&wrapped), Category::PermissionDenied);
        let moved = Error::from(capsid_identity::Error::Request);
        assert_eq!(moved.category(), Category::InvalidInput);
        let io = Error::from(capsid_identity::Error::from(io::Error::from(
            io::ErrorKind::NotFound,
        )));
        assert!(matches!(io, Error::Io(_)));
    }

    #[test]
    fn test_a_wrapped_vmm_error_keeps_its_category() {
        let wrapped = capsid_runtime::Error::conflict("command already attached").into_io();
        assert_eq!(io_category(&wrapped), Category::Conflict);
        let moved = Error::from(capsid_runtime::Error::unsupported("no docker runtime"));
        assert_eq!(moved.category(), Category::Unsupported);
        let pending = Error::from(capsid_runtime::Error::from(PendingReason::GpuCapacity));
        assert!(matches!(
            pending,
            Error::Pending(PendingReason::GpuCapacity)
        ));
    }

    #[test]
    fn test_an_error_survives_an_io_round_trip() {
        let quota = Error::quota("spent").into_io();
        assert_eq!(io_category(&quota), Category::QuotaExceeded);
        let back = Error::from(quota);
        assert!(matches!(
            back,
            Error::Rejected {
                category: Category::QuotaExceeded,
                ..
            }
        ));
        let invalid = Error::invalid("bad name").into_io();
        assert_eq!(invalid.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(io_category(&invalid).status(), 400);
    }

    #[test]
    fn test_a_response_body_round_trips() -> Result {
        let bytes = serde_json::to_vec(&Error::conflict("taken"))?;
        let error = Error::response(503, &bytes);
        assert_eq!(error.category(), Category::Conflict);
        assert_eq!(error.report().to_string(), "taken");
        let text = Error::response(404, b"plain text");
        assert_eq!(text.category(), Category::NotFound);
        Ok(())
    }

    #[test]
    fn test_a_response_body_reports_the_whole_chain() -> Result {
        let error =
            Error::internal("outer").with_source(io::Error::other(StoreError::conflict("taken")));
        assert_eq!(error.to_string(), "outer");
        let body = Error::response(500, &serde_json::to_vec(&error)?);
        assert_eq!(body.to_string(), "outer: taken");
        Ok(())
    }
}
