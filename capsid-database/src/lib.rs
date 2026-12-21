mod epoch;
pub mod records;
pub mod schema;
pub mod sql;
pub mod target;

use std::{borrow::Cow, fmt, io, result};

use capsid_core::{Categorized, Category, Failure, io_category, named_enum, range};
use capsid_model::{api::NOT_LEADER, placement::Refusal};
use serde::{Deserialize, Serialize};

pub use epoch::AuthorityEpoch;

pub type Result<T, E = StoreError> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Failure(Failure),

    #[error("state filesystem")]
    Io(#[from] io::Error),

    #[error("controller recovery authority: {0}")]
    Authority(Cow<'static, str>),

    #[error("state database")]
    Sqlite(#[from] rusqlite::Error),

    #[error("controller consensus")]
    Raft(#[from] capsid_raft::Error),

    #[error("state record")]
    Json(#[from] serde_json::Error),

    #[error("{0}")]
    Unplaced(Box<Refusal>),

    #[error("{NOT_LEADER}")]
    NotLeader,

    #[error(transparent)]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),

    #[error(transparent)]
    Host(capsid_host::Error),

    #[error(transparent)]
    Egress(capsid_egress::Error),

    #[error(transparent)]
    Identity(capsid_identity::Error),

    #[error(transparent)]
    Kms(#[from] capsid_kms::Error),
}

impl From<capsid_identity::Error> for StoreError {
    fn from(error: capsid_identity::Error) -> Self {
        match error {
            capsid_identity::Error::Io(error) => Self::Io(error),
            error => Self::Identity(error),
        }
    }
}

impl From<capsid_egress::Error> for StoreError {
    fn from(error: capsid_egress::Error) -> Self {
        match error {
            capsid_egress::Error::Io(error) => Self::Io(error),
            error => Self::Egress(error),
        }
    }
}

impl From<capsid_host::Error> for StoreError {
    fn from(error: capsid_host::Error) -> Self {
        match error {
            capsid_host::Error::Io(error) => Self::Io(error),
            error => Self::Host(error),
        }
    }
}

impl StoreError {
    capsid_core::failure_constructors!();

    pub fn missing(resource: Resource, name: impl fmt::Display) -> Self {
        Self::not_found(format!("{resource} not found: {name}"))
    }

    pub fn unplaced(refusal: Refusal) -> Self {
        Self::Unplaced(Box::new(refusal))
    }

    pub fn authority(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Authority(message.into())
    }

    pub fn into_io(self) -> io::Error {
        match self {
            Self::Io(error) => error,
            Self::Failure(failure) => failure.into_io(),
            error => Failure::wrap(error).into_io(),
        }
    }

    pub fn refusal(&self) -> Option<&Refusal> {
        match self {
            Self::Unplaced(refusal) => Some(refusal),
            _ => None,
        }
    }

    // Placement found no room, or the target was busy or over its quota; a
    // later attempt may succeed where retrying now would not.
    pub fn is_temporary_refusal(&self) -> bool {
        match self {
            Self::Unplaced(_) => true,
            Self::Failure(failure) => {
                matches!(failure.category(), Category::Busy | Category::QuotaExceeded)
            }
            _ => false,
        }
    }

    // A follower's refusal, with the leader's address when it is known.
    pub fn leader(&self) -> Option<Option<&str>> {
        match self {
            Self::NotLeader => Some(None),
            Self::Raft(capsid_raft::Error::NotLeader { leader }) => Some(leader.as_deref()),
            _ => None,
        }
    }

    pub fn is_infrastructure(&self) -> bool {
        match self {
            // A stored value that does not fit its type is damaged state,
            // which retrying cannot fix.
            Self::Sqlite(
                rusqlite::Error::ToSqlConversionFailure(_)
                | rusqlite::Error::IntegralValueOutOfRange(..)
                | rusqlite::Error::FromSqlConversionFailure(..),
            ) => false,
            Self::Io(_) | Self::Sqlite(_) | Self::Json(_) | Self::Authority(_) => true,
            _ => false,
        }
    }

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Unplaced(_)
            | Self::NotLeader
            | Self::Raft(
                capsid_raft::Error::NotLeader { .. }
                | capsid_raft::Error::NoLeader
                | capsid_raft::Error::NoQuorum
                | capsid_raft::Error::Io(_),
            ) => Category::Busy,
            Self::Io(error) => io_category(error),
            Self::Sqlite(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) =>
            {
                Category::StorageFull
            }
            // Only an integer above `i64::MAX` fails to bind, and what the
            // store binds beyond its own counters comes from the caller. A
            // stored value that does not fit fails on read and stays internal.
            Self::Sqlite(rusqlite::Error::ToSqlConversionFailure(_)) => Category::InvalidInput,
            Self::Model(error) => error.category(),
            Self::Protocol(error) => error.category(),
            Self::Host(error) => error.category(),
            Self::Egress(error) => error.category(),
            Self::Identity(error) => error.category(),
            Self::Kms(error) => error.category(),
            Self::Authority(_) | Self::Sqlite(_) | Self::Raft(_) | Self::Json(_) => {
                Category::Internal
            }
        }
    }
}

impl Categorized for StoreError {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Resource {
        Instance = "instance",
        Attempt = "attempt",
        Bundle = "bundle",
        Volume = "volume",
        Backup = "volume backup",
        Checkpoint = "checkpoint",
        Relocation = "relocation",
        Workspace = "workspace",
        Run = "run request",
        Workload = "workload",
        Action = "workload action",
        Ledger = "ledger",
        Fault = "fault",
        Bucket = "bucket",
        Object = "object",
        Dataset = "dataset",
        Operation = "operation",
        Revision = "workload revision",
        JobRun = "job run",
        JobGroup = "job group",
        Pool = "pool or claim",
        Function = "function",
        Call = "function call",
        Durable = "durable class or sandbox",
        Script = "script",
        PrivateNetwork = "private network",
        PrivateService = "private service",
        Hook = "hook",
        Kind = "kind",
        CustomObject = "object of a kind",
        EgressGrant = "network grant",
        EgressRevision = "network policy revision",
        ManagementIntent = "management intent",
        Project = "project",
        Token = "token",
        Secret = "secret",
        Issuer = "issuer",
        Route = "route",
        SharedAddress = "shared address",
        KmsKey = "KMS key",
        Authority = "certificate authority",
        OidcProvider = "OIDC provider",
        Session = "session",
        SignIn = "sign-in",
        Certificate = "certificate",
        ApiKey = "API key",
        Role = "role",
        Profile = "profile",
        Relationship = "relationship",
    }
}

impl From<capsid_core::UnknownName> for StoreError {
    fn from(error: capsid_core::UnknownName) -> Self {
        Self::Model(error.into())
    }
}

impl From<range::OutOfRange> for StoreError {
    fn from(error: range::OutOfRange) -> Self {
        Self::invalid(error.to_string())
    }
}
