use std::{error::Error as StdError, io, num::TryFromIntError};

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use capsid_core::{
    Categorized, Category, ErrorReport, Failure, find, io_category, range::OutOfRange,
    thread::Panicked,
};
use capsid_database::StoreError;
use capsid_model::{
    PendingReason,
    api::{self, FailureBody},
    placement::Blocked,
};
use capsid_protocol::{
    DigestError,
    image::{FailureCategory, ImageFailure},
    reason,
};
use capsid_runtime::ArtifactError;
use hyper::http;
use serde::{Serialize, Serializer};
use tokio::task::JoinError;

use crate::{ImageError, Result};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("{}", api::NOT_LEADER)]
    NotLeader { leader: Option<String> },

    #[error(transparent)]
    Pending(#[from] PendingReason),

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Io(#[from] io::Error),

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
    Client(capsid_client::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Egress(capsid_egress::Error),

    #[error(transparent)]
    Runtime(capsid_runtime::Error),

    #[error(transparent)]
    Identity(capsid_identity::Error),

    #[error(transparent)]
    Acme(#[from] capsid_acme::Error),

    #[error(transparent)]
    Oidc(#[from] capsid_oidc::Error),

    #[error(transparent)]
    Nix(capsid_nix::Error),
}

impl From<capsid_nix::Error> for Error {
    fn from(error: capsid_nix::Error) -> Self {
        match error {
            capsid_nix::Error::Io(error) => Self::Io(error),
            error @ capsid_nix::Error::Failure(_) => Self::Nix(error),
        }
    }
}

impl From<capsid_identity::Error> for Error {
    fn from(error: capsid_identity::Error) -> Self {
        match error {
            capsid_identity::Error::Io(error) => Self::Io(error),
            error => Self::Identity(error),
        }
    }
}

impl From<capsid_runtime::Error> for Error {
    fn from(error: capsid_runtime::Error) -> Self {
        match error {
            capsid_runtime::Error::Io(error) => Self::Io(error),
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
            capsid_egress::Error::Io(error) => Self::Io(error),
            error => Self::Egress(error),
        }
    }
}

impl From<capsid_client::Error> for Error {
    fn from(error: capsid_client::Error) -> Self {
        match error {
            capsid_client::Error::Io(error) => Self::Io(error),
            error => Self::Client(error),
        }
    }
}

// An egress authority that `capsid` implements reports its failure to the
// gateway with the category it had here.
impl From<Error> for capsid_egress::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Io(error) => Self::Io(error),
            Error::Egress(error) => error,
            error => Self::Failure(Failure::wrap(error)),
        }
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
    capsid_core::failure_constructors!();

    // Every failed authentication gets the same reply, so it does not tell a
    // caller whether a token exists, was revoked, or has expired.
    pub fn invalid_token() -> Self {
        Self::unauthenticated("invalid or expired token")
    }

    pub fn not_leader(leader: Option<String>) -> Self {
        Self::NotLeader { leader }
    }

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            Self::Failure(failure) => failure.into_io(),
            error => Failure::wrap(error).into_io(),
        }
    }

    // Why the work this error holds back waits, with the workers that refused
    // it when placement did.
    pub fn blocked(&self) -> Blocked {
        let store = match self {
            Self::Store(error) => Some(error),
            error => find::<StoreError>(error),
        };
        Blocked::new(&reason::of(self), store.and_then(StoreError::refusal))
    }

    // Why the work waits, when a worker had no room for it.
    pub fn pending(&self) -> Option<PendingReason> {
        match self {
            Self::Pending(reason) | Self::Runtime(capsid_runtime::Error::Pending(reason)) => {
                Some(*reason)
            }
            error => find::<PendingReason>(error).copied(),
        }
    }

    // A follower's refusal, with the leader's address when it is known.
    pub fn leader(&self) -> Option<Option<&str>> {
        match self {
            Self::NotLeader { leader } | Self::Raft(capsid_raft::Error::NotLeader { leader }) => {
                Some(leader.as_deref())
            }
            Self::Store(error) => error.leader(),
            Self::Client(capsid_client::Error::NotLeader) => Some(None),
            Self::Failure(failure) => failure.source().and_then(leader_in),
            Self::Io(error) => leader_in(error),
            _ => None,
        }
    }

    // The category a failure or a typed error set, as opposed to one read
    // from the kind of a plain I/O error.
    pub fn typed_category(&self) -> Option<Category> {
        match self {
            Self::Io(error) => find::<Failure>(error).map(Failure::category),
            error => Some(error.category()),
        }
    }

    // The I/O error at the root of this one, when there is one.
    pub fn io(&self) -> Option<&io::Error> {
        match self {
            Self::Io(error) => Some(error),
            error => find::<io::Error>(error),
        }
    }

    // A store failure that the next poll retries instead of failing the work
    // it was advancing.
    pub fn is_infrastructure(&self) -> bool {
        matches!(self, Self::Store(error) if error.is_infrastructure())
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::NotLeader { .. } | Self::Pending(_) => Category::Busy,
            Self::Model(error) => error.category(),
            Self::Io(error) => io_category(error),
            Self::Json(error) if error.is_io() => Category::Internal,
            Self::Json(_) | Self::Digest(_) => Category::InvalidInput,
            Self::Nix(error) => error.category(),
            Self::Store(error) => error.category(),
            Self::Image(error) => error.category(),
            Self::Registry(error) => error.category(),
            Self::Protocol(error) => error.category(),
            Self::Files(error) => error.category(),
            Self::Raft(error) => error.category(),
            Self::Peer(error) => error.category(),
            Self::Client(error) => error.category(),
            Self::Host(error) => error.category(),
            Self::Egress(error) => error.category(),
            Self::Runtime(error) => error.category(),
            Self::Identity(error) => error.category(),
            Self::Acme(error) => error.category(),
            Self::Oidc(error) => error.category(),
        }
    }

    pub fn status(&self) -> StatusCode {
        StatusCode::from_u16(self.category().status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    pub fn image_failure(&self, fallback: FailureCategory) -> ImageFailure {
        let failure = match self {
            Self::Image(ImageError::Failure(failure)) => Some(failure),
            error => find::<ImageFailure>(error),
        };
        if let Some(failure) = failure {
            return failure.clone();
        }

        let registry = match self {
            Self::Registry(registry) => Some(registry),
            error => find::<capsid_registry::Error>(error),
        };
        if let Some(registry) = registry {
            return match registry {
                capsid_registry::Error::Io(error) => ImageFailure::from_io(error, fallback),
                registry => ImageFailure::new(registry.image_category(), registry.report()),
            };
        }

        let image = match self {
            Self::Image(ImageError::Archive(image))
            | Self::Runtime(capsid_runtime::Error::Image(image))
            | Self::Client(capsid_client::Error::Image(image)) => Some(image),
            error => find::<capsid_image::Error>(error),
        };
        if let Some(image) = image {
            return ImageFailure::new(image.image_category(), image.report());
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

        match serde_json::from_slice::<FailureBody<'_>>(bytes) {
            Ok(body) => Self::failure(body.failure, body.reason.into_owned()),
            Err(_) => Self::failure(
                Category::from_status(status.as_u16()),
                String::from_utf8_lossy(bytes).into_owned(),
            ),
        }
    }
}

// A follower's refusal that crossed a type-erased boundary, such as an
// `io::Result` API, inside a failure.
#[expect(
    clippy::option_option,
    reason = "matches `Error::leader`: `None` for another error, `Some(None)` for a refusal that names no leader"
)]
fn leader_in<'a>(error: &'a (dyn StdError + 'static)) -> Option<Option<&'a str>> {
    match find::<Error>(error) {
        Some(error) => error.leader(),
        None => find::<StoreError>(error).and_then(StoreError::leader),
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error.into())
    }
}

impl From<TryFromIntError> for Error {
    fn from(error: TryFromIntError) -> Self {
        Self::internal("integer is out of range").with_source(error)
    }
}

impl From<uuid::Error> for Error {
    fn from(error: uuid::Error) -> Self {
        Self::internal("malformed identifier").with_source(error)
    }
}

impl From<http::Error> for Error {
    fn from(error: http::Error) -> Self {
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

impl From<JoinError> for Error {
    fn from(error: JoinError) -> Self {
        Self::internal("background task failed").with_source(error)
    }
}

// A delegated operation reports its failure to the client with the category
// it had in the host.
impl From<Error> for capsid_client::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Io(error) => Self::Io(error),
            Error::Client(error) => error,
            error => Self::Failure(Failure::wrap(error)),
        }
    }
}

impl Serialize for Error {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        FailureBody {
            failure: self.category(),
            reason: self.report().to_string().into(),
        }
        .serialize(serializer)
    }
}

impl From<capsid_core::UnknownName> for Error {
    fn from(error: capsid_core::UnknownName) -> Self {
        Self::Model(error.into())
    }
}

impl From<Panicked> for Error {
    fn from(error: Panicked) -> Self {
        Self::internal(error.to_string())
    }
}

impl From<OutOfRange> for Error {
    fn from(error: OutOfRange) -> Self {
        Self::invalid(error.to_string())
    }
}

capsid_core::errno_conversion!(Error);
