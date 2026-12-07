use capsid_database::{Result, StoreError, records};
use capsid_model::{ProjectId, RequestId, time::UnixMillis};
use rusqlite::{
    Connection, OptionalExtension, ToSql, params,
    types::{ToSqlOutput, ValueRef},
};
use serde::{Serialize, de::DeserializeOwned};

// A receipt lets a client retry a request and read what it made. After this
// window the request ID is new again, and the receipt no longer counts toward
// its project's request history.
pub(crate) const RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

// Expired receipts that one insert removes, so that no request pays for a
// long backlog.
const PRUNE_BATCH: u32 = 64;

const SELECT: &str =
    "SELECT project, record FROM requests WHERE kind = ?1 AND request = ?2 AND created >= ?3";

const INSERT: &str =
    "INSERT INTO requests (kind, request, project, created, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const COUNT: &str =
    "SELECT COUNT(*) FROM requests WHERE kind = ?1 AND project = ?2 AND created >= ?3";

const EXPIRED: &str = "DELETE FROM requests WHERE kind = ?1 AND request = ?2 AND created < ?3";

const PRUNE: &str = "
    DELETE FROM requests WHERE rowid IN (
        SELECT rowid FROM requests WHERE created < ?1 ORDER BY created LIMIT ?2)";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestKind {
    Access,
    Checkpoint,
    Durable,
    Egress,
    EgressGrant,
    JobGroup,
    Ledger,
    ManagedSecret,
    NodePolicy,
    Pool,
    PrivateNetwork,
    Project,
    Script,
    Template,
    Token,
    Volume,
    Workload,
    Workspace,
}

impl RequestKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Access => "access",
            Self::Checkpoint => "checkpoint",
            Self::Durable => "durable",
            Self::Egress => "egress",
            Self::EgressGrant => "egress_grant",
            Self::JobGroup => "job_group",
            Self::Ledger => "ledger",
            Self::ManagedSecret => "managed_secret",
            Self::NodePolicy => "node_policy",
            Self::Pool => "pool",
            Self::PrivateNetwork => "private_network",
            Self::Project => "project",
            Self::Script => "script",
            Self::Template => "template",
            Self::Token => "token",
            Self::Volume => "volume",
            Self::Workload => "workload",
            Self::Workspace => "workspace",
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Access => "grant",
            Self::Checkpoint => "checkpoint",
            Self::Durable => "durable class",
            Self::Egress => "network",
            Self::EgressGrant => "network grant",
            Self::JobGroup => "job group",
            Self::Ledger => "ledger",
            Self::ManagedSecret => "secret",
            Self::NodePolicy => "node policy",
            Self::Pool => "pool",
            Self::PrivateNetwork => "private network",
            Self::Project => "project",
            Self::Script => "script",
            Self::Template => "template",
            Self::Token => "token",
            Self::Volume => "volume",
            Self::Workload => "workload",
            Self::Workspace => "workspace",
        }
    }

    pub(crate) fn reused(self) -> StoreError {
        StoreError::conflict(format!(
            "request ID was already used for a different {} request",
            self.noun()
        ))
    }
}

impl ToSql for RequestKind {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(ValueRef::Text(
            self.as_str().as_bytes(),
        )))
    }
}

// Receipts older than this are expired.
pub(crate) fn horizon() -> UnixMillis {
    UnixMillis::from_ms(UnixMillis::now().as_ms().saturating_sub(RETENTION_MS))
}

// Without a scope a record goes to `default`, as `ControllerStore::project`
// says, so its receipt belongs there too.
pub(crate) fn owner(project: Option<ProjectId>) -> ProjectId {
    project.unwrap_or(ProjectId::DEFAULT)
}

// A request ID that another project used is reported as reused, the same way
// a different request under that ID is, so the reply says nothing about it.
// A lookup outside any project matches every receipt.
pub(crate) fn get<T: DeserializeOwned>(
    connection: &Connection,
    project: Option<ProjectId>,
    kind: RequestKind,
    request: RequestId,
) -> Result<Option<T>> {
    let row = connection
        .prepare_cached(SELECT)?
        .query_row(params![kind, request, horizon()], |row| {
            Ok((row.get::<_, ProjectId>(0)?, row.get::<_, String>(1)?))
        })
        .optional()?;
    let Some((owner, record)) = row else {
        return Ok(None);
    };
    if project.is_some_and(|project| project != owner) {
        return Err(kind.reused());
    }
    records::decode(&record).map(Some)
}

pub(crate) fn replay<R: DeserializeOwned, T>(
    connection: &Connection,
    project: Option<ProjectId>,
    kind: RequestKind,
    request: RequestId,
    select: impl FnOnce(R) -> Option<T>,
) -> Result<Option<T>> {
    match get(connection, project, kind, request)? {
        None => Ok(None),
        Some(receipt) => select(receipt).map(Some).ok_or_else(|| kind.reused()),
    }
}

// Deletes a batch of receipts whose window ended before `now`.
pub(crate) fn prune(connection: &Connection, now: UnixMillis) -> Result<()> {
    let horizon = UnixMillis::from_ms(now.as_ms().saturating_sub(RETENTION_MS));
    connection
        .prepare_cached(PRUNE)?
        .execute(params![horizon, PRUNE_BATCH])?;
    Ok(())
}

pub(crate) fn insert<T: Serialize + ?Sized>(
    connection: &Connection,
    project: Option<ProjectId>,
    kind: RequestKind,
    request: RequestId,
    receipt: &T,
) -> Result<()> {
    let horizon = horizon();
    connection
        .prepare_cached(EXPIRED)?
        .execute(params![kind, request, horizon])?;
    connection
        .prepare_cached(PRUNE)?
        .execute(params![horizon, PRUNE_BATCH])?;
    connection.prepare_cached(INSERT)?.execute(params![
        kind,
        request,
        owner(project),
        UnixMillis::now(),
        records::encode(receipt)?
    ])?;
    Ok(())
}

// The project's receipts of `kind` within the retention window.
pub(crate) fn count(
    connection: &Connection,
    kind: RequestKind,
    project: Option<ProjectId>,
) -> Result<u64> {
    records::count(connection, COUNT, params![kind, owner(project), horizon()])
}

// Refuses a new request once the project's receipts of `kind`, with the
// `reserved` records that share their budget, reach `maximum`.
pub(crate) fn ensure_capacity(
    connection: &Connection,
    kind: RequestKind,
    project: Option<ProjectId>,
    reserved: u64,
    maximum: u64,
) -> Result<()> {
    if count(connection, kind, project)? + reserved >= maximum {
        return Err(StoreError::quota_exceeded(format!(
            "the project made {maximum} {} requests in the last day, its limit",
            kind.noun()
        )));
    }
    Ok(())
}
