use capsid_core::{named_enum, sql_text, units::DAY_MS};
use capsid_database::{Result, StoreError, records};
use capsid_model::{ProjectId, RequestId, time::UnixMillis};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::scope::Scope;

// A receipt lets a client retry a request and read what it made. After this
// window the receipt no longer counts toward its project's request history, and
// the request ID is new again once a prune removed it.
pub(crate) const RETENTION_MS: u64 = DAY_MS;

// Expired receipts that one insert removes, so that no request pays for a
// long backlog.
const PRUNE_BATCH: u32 = 64;

const RECEIPT_BY_REQUEST: &str =
    "SELECT project, record FROM requests WHERE kind = ?1 AND request = ?2";

const INSERT_RECEIPT: &str =
    "INSERT INTO requests (kind, request, project, created_at, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const COUNT_RECEIPTS: &str =
    "SELECT COUNT(*) FROM requests WHERE kind = ?1 AND project = ?2 AND created_at >= ?3";

const PRUNE_RECEIPTS: &str = "
    DELETE FROM requests WHERE rowid IN (
        SELECT rowid FROM requests WHERE created_at < ?1 ORDER BY created_at LIMIT ?2)";

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) enum RequestKind {
        Access = "access",
        Admission = "admission",
        ApiKey = "api_key",
        Authority = "authority",
        Bucket = "bucket",
        Checkpoint = "checkpoint",
        Dataset = "dataset",
        Durable = "durable",
        Egress = "egress",
        EgressGrant = "egress_grant",
        Fault = "fault",
        Function = "function",
        Image = "image",
        JobGroup = "job_group",
        KmsKey = "kms_key",
        Ledger = "ledger",
        ManagedSecret = "managed_secret",
        NodePolicy = "node_policy",
        Pool = "pool",
        PrivateNetwork = "private_network",
        Project = "project",
        Relocation = "relocation",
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
            Self::Authority => "certificate authority",
            Self::Bucket => "bucket",
            Self::Checkpoint => "checkpoint",
            Self::Dataset => "dataset",
            Self::Durable => "durable class",
            Self::Egress => "network",
            Self::EgressGrant => "network grant",
            Self::Fault => "fault",
            Self::Function => "function",
            Self::Image => "image",
            Self::JobGroup => "job group",
            Self::KmsKey => "KMS key",
            Self::Ledger => "ledger",
            Self::ManagedSecret => "secret",
            Self::NodePolicy => "node policy",
            Self::Pool => "pool",
            Self::PrivateNetwork => "private network",
            Self::Project => "project",
            Self::Relocation => "move",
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

// For a request ID that a run, an instance, or an operation has, which keep
// their own request and have no receipt.
pub(crate) fn reused() -> StoreError {
    StoreError::conflict("request ID was already used for a different request")
}

// Receipts older than this are expired.
pub(crate) fn horizon(now: UnixMillis) -> UnixMillis {
    now.before(RETENTION_MS)
}

// Without a scope a record goes to `default`, as `ControllerStore::project`
// says, so its receipt belongs there too.
pub(crate) fn owner(scope: Scope) -> ProjectId {
    scope.project().unwrap_or(ProjectId::DEFAULT)
}

// A request ID that another project used is reported as reused, the same way
// a different request under that ID is, so the reply says nothing about it.
// A lookup outside any project matches every receipt.
fn stored(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
) -> Result<Option<String>> {
    let row = records::row(
        connection,
        RECEIPT_BY_REQUEST,
        params![kind, request],
        |row| Ok((row.get::<_, ProjectId>(0)?, row.get::<_, String>(1)?)),
    )?;
    let Some((owner, record)) = row else {
        return Ok(None);
    };
    if scope.project().is_some_and(|project| project != owner) {
        return Err(kind.reused());
    }
    Ok(Some(record))
}

pub(crate) fn get<T: DeserializeOwned>(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
) -> Result<Option<T>> {
    stored(connection, scope, kind, request)?
        .map(|record| records::decode(&record))
        .transpose()
}

// Whether the request ID is taken, for a caller that only needs to know
// whether its own request ran before.
pub(crate) fn exists(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
) -> Result<bool> {
    Ok(stored(connection, scope, kind, request)?.is_some())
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

// Deletes a batch of expired receipts.
pub(crate) fn prune(connection: &Connection, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        PRUNE_RECEIPTS,
        params![horizon(now), PRUNE_BATCH],
    )?;
    Ok(())
}

pub(crate) fn insert<T: Serialize + ?Sized>(
    connection: &Connection,
    scope: Scope,
    kind: RequestKind,
    request: RequestId,
    receipt: &T,
    now: UnixMillis,
) -> Result<()> {
    prune(connection, now)?;
    records::execute(
        connection,
        INSERT_RECEIPT,
        params![kind, request, owner(scope), now, records::encode(receipt)?],
    )?;
    Ok(())
}

// The project's receipts of `kind` within the retention window.
pub(crate) fn count(
    connection: &Connection,
    kind: RequestKind,
    scope: Scope,
    now: UnixMillis,
) -> Result<u64> {
    records::count(
        connection,
        COUNT_RECEIPTS,
        params![kind, owner(scope), horizon(now)],
    )
}

// Refuses a new request once the project's receipts of `kind`, with the
// `reserved` records that share their budget, reach `maximum`.
pub(crate) fn ensure_capacity(
    connection: &Connection,
    kind: RequestKind,
    scope: Scope,
    reserved: u64,
    maximum: u64,
    now: UnixMillis,
) -> Result<()> {
    if count(connection, kind, scope, now)? + reserved >= maximum {
        return Err(StoreError::quota_exceeded(format!(
            "the project made {maximum} {} requests in the last day, its limit",
            kind.noun()
        )));
    }
    Ok(())
}
