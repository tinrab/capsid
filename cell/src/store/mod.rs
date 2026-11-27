mod authority;
mod clock;
pub(crate) mod controller;
mod images;
mod prunes;
mod pulls;
mod receipts;
mod records;
mod recovery;
mod schema;
mod sql;
mod target;
pub(crate) mod worker;

use std::{borrow::Cow, fmt, path::Path, str::FromStr};

pub(crate) use authority::{
    Authority, FIRST_MEMBER, Leadership, ReplicatedConnection, check_recovery_projection,
    prepare_join, registry_path, serve_raft,
};
pub use authority::{ControllerRole, ControllerStatus};
use cell_host::{FileKind, StateLayout, file_kind};
use cell_model::{Category, api::NOT_LEADER, versions};
pub(crate) use clock::Clock;
pub(crate) use controller::{
    Backend, Backends, GrantReport, Placement, PoolAccess, has_local_instances, recovery_ownership,
    referenced_images,
};
pub use controller::{ControllerStore, ManagementLease, NewInstance};
pub(crate) use images::{ImageCatalog, ImageTransaction};
pub(crate) use prunes::PruneJournal;
pub(crate) use pulls::PullJournal;
pub(crate) use recovery::OfflineDatabase;
use rusqlite::Connection;
use schema::Database;
pub(crate) use sql::Transactions;
pub(crate) use target::Target;
pub use worker::WorkerJournal;
pub(crate) use worker::{check_enrollment_state, check_worker_cluster, cluster_worker};

use crate::error::{Error, io_category};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{resource} not found: {name}")]
    NotFound { resource: Resource, name: String },

    #[error("state filesystem")]
    Io(#[from] std::io::Error),

    #[error("controller recovery authority: {0}")]
    Authority(Cow<'static, str>),

    #[error("state database")]
    Sqlite(#[from] rusqlite::Error),

    #[error("controller consensus")]
    Raft(#[from] cell_raft::Error),

    #[error("state record")]
    Json(#[from] serde_json::Error),

    #[error("{0}")]
    Busy(Cow<'static, str>),

    #[error("{0}")]
    QuotaExceeded(Cow<'static, str>),

    #[error("{0}")]
    Conflict(Cow<'static, str>),

    #[error("{0}")]
    Denied(Cow<'static, str>),

    #[error("{0}")]
    Invalid(Cow<'static, str>),

    #[error(transparent)]
    Model(#[from] cell_model::Error),

    #[error(transparent)]
    Host(cell_host::Error),

    #[error("corrupt state record: {0}")]
    Corrupt(Cow<'static, str>),

    #[error("{NOT_LEADER}")]
    NotLeader,

    #[error(transparent)]
    Rejected(Box<Error>),
}

impl From<Error> for StoreError {
    fn from(error: Error) -> Self {
        match error {
            Error::Store(error) => error,
            error => Self::Rejected(Box::new(error)),
        }
    }
}

impl From<cell_egress::Error> for StoreError {
    fn from(error: cell_egress::Error) -> Self {
        Error::from(error).into()
    }
}

impl From<cell_host::Error> for StoreError {
    fn from(error: cell_host::Error) -> Self {
        match error {
            cell_host::Error::Io(error) => Self::Io(error),
            cell_host::Error::Model(error) => Self::Model(error),
            error => Self::Host(error),
        }
    }
}

impl From<cell_protocol::Error> for StoreError {
    fn from(error: cell_protocol::Error) -> Self {
        Self::Io(error.into())
    }
}

impl StoreError {
    pub(crate) fn not_found(resource: Resource, name: impl Into<String>) -> Self {
        Self::NotFound {
            resource,
            name: name.into(),
        }
    }

    pub(crate) fn invalid(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Invalid(message.into())
    }

    pub(crate) fn conflict(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Conflict(message.into())
    }

    pub(crate) fn busy(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Busy(message.into())
    }

    pub(crate) fn quota_exceeded(message: impl Into<Cow<'static, str>>) -> Self {
        Self::QuotaExceeded(message.into())
    }

    pub(crate) fn denied(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Denied(message.into())
    }

    pub(crate) fn corrupt(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Corrupt(message.into())
    }

    pub(crate) fn authority(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Authority(message.into())
    }

    pub(crate) fn is_infrastructure(&self) -> bool {
        matches!(
            self,
            Self::Io(_) | Self::Sqlite(_) | Self::Json(_) | Self::Authority(_)
        )
    }

    pub(crate) fn category(&self) -> Category {
        match self {
            Self::NotFound { .. } => Category::NotFound,
            Self::Busy(_) | Self::NotLeader => Category::Busy,
            Self::QuotaExceeded(_) => Category::QuotaExceeded,
            Self::Conflict(_) => Category::Conflict,
            Self::Denied(_) => Category::PermissionDenied,
            Self::Io(error) => io_category(error),
            Self::Sqlite(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) =>
            {
                Category::StorageFull
            }
            Self::Raft(cell_raft::Error::NotLeader { .. }) => Category::Busy,
            Self::Invalid(_) => Category::InvalidInput,
            Self::Model(error) => error.category(),
            Self::Host(error) => error.category(),
            Self::Rejected(error) => error.category(),
            Self::Authority(_)
            | Self::Corrupt(_)
            | Self::Sqlite(_)
            | Self::Raft(_)
            | Self::Json(_) => Category::Internal,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Instance,

    Attempt,

    Template,

    Volume,

    Checkpoint,

    Workspace,

    Run,

    Workload,

    Ledger,

    Operation,

    Revision,

    JobRun,

    JobGroup,

    Pool,

    PrivateNetwork,

    EgressGrant,

    ManagementIntent,
}

impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Instance => "instance",
            Self::Attempt => "attempt",
            Self::Template => "template",
            Self::Volume => "volume",
            Self::Checkpoint => "checkpoint",
            Self::Workspace => "workspace",
            Self::Run => "run request",
            Self::Workload => "workload",
            Self::Ledger => "ledger",
            Self::Operation => "operation",
            Self::Revision => "workload revision",
            Self::JobRun => "job run",
            Self::JobGroup => "job group",
            Self::Pool => "pool or claim",
            Self::PrivateNetwork => "private network",
            Self::EgressGrant => "network grant",
            Self::ManagementIntent => "management intent",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuthorityEpoch(uuid::Uuid);

impl fmt::Display for AuthorityEpoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for AuthorityEpoch {
    type Err = StoreError;

    fn from_str(value: &str) -> Result<Self, StoreError> {
        Self::from_record(value)
    }
}

impl AuthorityEpoch {
    fn from_record(value: &str) -> Result<Self, StoreError> {
        uuid::Uuid::parse_str(value)
            .map(Self)
            .map_err(|_| StoreError::authority("invalid controller authority epoch"))
    }
}

pub(crate) fn check_controller_binding(root: &Path) -> Result<(), StoreError> {
    let path = root.worker_db();
    match file_kind(&path)? {
        FileKind::Missing => return Ok(()),
        FileKind::Regular => {}
        FileKind::Other => {
            return Err(StoreError::authority(
                "worker journal is not a regular file",
            ));
        }
    }

    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == 0 {
        // A journal that was never initialized holds no ownership or binding.
        return Ok(());
    }

    if version != versions::STORE_SCHEMA {
        return Err(StoreError::conflict(format!(
            "unsupported worker database schema {version}"
        )));
    }

    if let Some(epoch) = worker::validate(&connection)? {
        authority::check_bound_epoch(&root.controller_db(), &epoch)?;
    }
    Ok(())
}
