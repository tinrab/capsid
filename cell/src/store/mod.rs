mod authority;
pub(crate) mod controller;
mod receipts;
mod records;
mod schema;
mod sql;
pub(crate) mod worker;

use std::{borrow::Cow, fmt, fs, io::ErrorKind, path::Path, str::FromStr};

pub(crate) use authority::{
    Connection as Replicated, FIRST_MEMBER, Leadership, NOT_LEADER, check_recovery_projection,
    prepare_join, registry_path, serve_raft,
};
use cell_model::Category;
pub(crate) use controller::{
    Backend, Backends, GrantReport, Placement, PoolAccess, drain, failure, find_volume,
    has_local_instances, job_groups, management_reservations, recovery_ownership,
    referenced_images, volumes, workloads,
};
pub use controller::{ControllerStore, Creation, ManagementLease, NewInstance, RegistryLogin};
use rusqlite::Connection;
pub(crate) use schema::{Database, open};
pub use sql::Selector;
pub(crate) use sql::Transactions;
pub use worker::WorkerJournal;
pub(crate) use worker::{check_enrollment_state, check_worker_cluster, cluster_worker};

use crate::{
    error::{Error, io_category},
    host::StateLayout,
    versions,
};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{resource} not found: {name}")]
    NotFound { resource: Resource, name: String },

    #[error("state filesystem")]
    Io(#[from] std::io::Error),

    #[error("controller recovery authority: {0}")]
    Authority(String),

    #[error("state database")]
    Sqlite(#[from] rusqlite::Error),

    #[error("controller consensus")]
    Raft(#[from] cell_raft::Error),

    #[error("state record")]
    Json(#[from] serde_json::Error),

    #[error("{0}")]
    Busy(&'static str),

    #[error("{0}")]
    QuotaExceeded(&'static str),

    #[error("{0}")]
    Conflict(String),

    #[error("{0}")]
    Denied(String),

    #[error("corrupt state record: {0}")]
    Corrupt(&'static str),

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

impl From<cell_model::Error> for StoreError {
    fn from(error: cell_model::Error) -> Self {
        Self::Rejected(Box::new(error.into()))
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
        Error::invalid(message).into()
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
            .map_err(|_| StoreError::Authority("invalid controller authority epoch".to_owned()))
    }
}

pub(crate) fn check_controller_binding(root: &Path) -> Result<(), StoreError> {
    let path = root.worker_db();
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(StoreError::Authority(
                "worker journal is not a regular file".to_owned(),
            ));
        }
        Ok(_) => {}
    }

    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == 0 {
        // A journal that was never initialized holds no ownership or binding.
        return Ok(());
    }

    if version != versions::STORE_SCHEMA {
        return Err(StoreError::Conflict(format!(
            "unsupported worker database schema {version}"
        )));
    }

    worker::node::read_identity(&connection)?;
    worker::node::read_cluster(&connection)?;
    worker::node::read_role(&connection)?;
    worker::agent::read(&connection)?;
    worker::execution::read(&connection)?;
    worker::management::check_worker_tables(&connection)?;
    if let Some(epoch) = worker::authority(&connection)? {
        authority::check_bound_epoch(&root.controller_db(), &epoch)?;
    }
    Ok(())
}
