use capsid_core::{named_enum, sql_text, units::DAY_MS};
use capsid_database::{Result, StoreError, records};
use capsid_model::{ProjectId, RequestId, time::UnixMillis};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::scope::Scope;

// A receipt lets a client retry a request and read what it made. After this
// window the request ID is new again, and the receipt no longer counts toward
// its project's request history.
pub(crate) const RETENTION_MS: u64 = DAY_MS;

// Expired receipts that one insert removes, so that no request pays for a
// long backlog.
const PRUNE_BATCH: u32 = 64;

const RECEIPT_BY_REQUEST: &str =
    "SELECT project, record FROM requests WHERE kind = ?1 AND request = ?2 AND created >= ?3";

const INSERT_RECEIPT: &str =
    "INSERT INTO requests (kind, request, project, created, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const COUNT: &str =
    "SELECT COUNT(*) FROM requests WHERE kind = ?1 AND project = ?2 AND created >= ?3";

const EXPIRED: &str = "DELETE FROM requests WHERE kind = ?1 AND request = ?2 AND created < ?3";

const PRUNE: &str = "
    DELETE FROM requests WHERE rowid IN (
        SELECT rowid FROM requests WHERE created < ?1 ORDER BY created LIMIT ?2)";

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) enum RequestKind {
        Access = "access",
        Admission = "admission",
        ApiKey = "api_key",
        Bucket = "bucket",
        Checkpoint = "checkpoint",
        Dataset = "dataset",
        Durable = "durable",
        Egress = "egress",
        EgressGrant = "egress_grant",
        Fault = "fault",
        JobGroup = "job_group",
        Ledger = "ledger",
        ManagedSecret = "managed_secret",
        NodePolicy = "node_policy",
        Pool = "pool",
        PrivateNetwork = "private_network",
        Project = "project",
        Script = "script",
        Token = "token",
        Volume = "volume",
        Workload = "workload",
        Workspace = "workspace",
    }
}

sql_text!(RequestKind);

impl RequestKind {
    fn noun(self) -> &'static str {
        match self {
            Self::Access => "grant",
            Self::Admission => "admission",
            Self::ApiKey => "API key",
            Self::Bucket => "bucket",
            Self::Checkpoint => "checkpoint",
            Self::Dataset => "dataset",
            Self::Durable => "durable class",
            Self::Egress => "network",
            Self::EgressGrant => "network grant",
            Self::Fault => "fault",
            Self::JobGroup => "job group",
            Self::Ledger => "ledger",
            Self::ManagedSecret => "secret",
            Self::NodePolicy => "node policy",
            Self::Pool => "pool",
            Self::PrivateNetwork => "private network",
            Self::Project => "project",
            Self::Script => "script",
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

// Receipts older than this are expired.
pub(crate) fn horizon() -> UnixMillis {
    UnixMillis::now().before(RETENTION_MS)
}

// Without a scope a record goes to `default`, as `ControllerStore::project`
// says, so its receipt belongs there too.
pub(crate) fn owner(scope: Scope) -> ProjectId {
    scope.project().unwrap_or(ProjectId::DEFAULT)
}

// A request ID that another project used is reported as reused, the same way
// a different request under that ID is, so the reply says nothing about it.
// A lookup outside any project matches every receipt.
pub(crate) fn get<T: DeserializeOwned>(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
) -> Result<Option<T>> {
    let row = records::row(
        connection,
        RECEIPT_BY_REQUEST,
        params![kind, request, horizon()],
        |row| Ok((row.get::<_, ProjectId>(0)?, row.get::<_, String>(1)?)),
    )?;
    let Some((owner, record)) = row else {
        return Ok(None);
    };
    if scope.project().is_some_and(|project| project != owner) {
        return Err(kind.reused());
    }
    records::decode(&record).map(Some)
}

pub(crate) fn replay<R: DeserializeOwned, T>(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
    select: impl FnOnce(R) -> Option<T>,
) -> Result<Option<T>> {
    match get(connection, scope, kind, request)? {
        None => Ok(None),
        Some(receipt) => select(receipt).map(Some).ok_or_else(|| kind.reused()),
    }
}

// Deletes a batch of receipts whose window ended before `now`.
pub(crate) fn prune(connection: &Connection, now: UnixMillis) -> Result<()> {
    let horizon = now.before(RETENTION_MS);
    records::execute(connection, PRUNE, params![horizon, PRUNE_BATCH])?;
    Ok(())
}

pub(crate) fn insert<T: Serialize + ?Sized>(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
    receipt: &T,
) -> Result<()> {
    let horizon = horizon();
    records::execute(connection, EXPIRED, params![kind, request, horizon])?;
    records::execute(connection, PRUNE, params![horizon, PRUNE_BATCH])?;
    records::execute(
        connection,
        INSERT_RECEIPT,
        params![
            kind,
            request,
            owner(scope),
            UnixMillis::now(),
            records::encode(receipt)?
        ],
    )?;
    Ok(())
}

// The project's receipts of `kind` within the retention window.
pub(crate) fn count(connection: &Connection, kind: RequestKind, scope: Scope) -> Result<u64> {
    records::count(connection, COUNT, params![kind, owner(scope), horizon()])
}

// Refuses a new request once the project's receipts of `kind`, with the
// `reserved` records that share their budget, reach `maximum`.
pub(crate) fn ensure_capacity(
    connection: &Connection,
    kind: RequestKind,
    scope: Scope,
    reserved: u64,
    maximum: u64,
) -> Result<()> {
    if count(connection, kind, scope)? + reserved >= maximum {
        return Err(StoreError::quota_exceeded(format!(
            "the project made {maximum} {} requests in the last day, its limit",
            kind.noun()
        )));
    }
    Ok(())
}
