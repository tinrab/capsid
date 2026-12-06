use capsid_database::{Result, StoreError, records};
use capsid_model::{ProjectId, RequestId};
use rusqlite::{
    Connection, OptionalExtension, ToSql, params,
    types::{ToSqlOutput, ValueRef},
};
use serde::{Serialize, de::DeserializeOwned};

const SELECT: &str = "SELECT project, record FROM requests WHERE kind=?1 AND request=?2";

const INSERT: &str =
    "INSERT INTO requests (kind, request, project, record) VALUES (?1, ?2, ?3, ?4)";

const COUNT: &str = "SELECT COUNT(*) FROM requests WHERE kind=?1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestKind {
    Checkpoint,
    Egress,
    EgressGrant,
    JobGroup,
    Ledger,
    ManagedSecret,
    NodePolicy,
    Pool,
    PrivateNetwork,
    Project,
    Template,
    Token,
    Volume,
    Workload,
    Workspace,
}

impl RequestKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::Egress => "egress",
            Self::EgressGrant => "egress_grant",
            Self::JobGroup => "job_group",
            Self::Ledger => "ledger",
            Self::ManagedSecret => "managed_secret",
            Self::NodePolicy => "node_policy",
            Self::Pool => "pool",
            Self::PrivateNetwork => "private_network",
            Self::Project => "project",
            Self::Template => "template",
            Self::Token => "token",
            Self::Volume => "volume",
            Self::Workload => "workload",
            Self::Workspace => "workspace",
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::Egress => "network",
            Self::EgressGrant => "network grant",
            Self::JobGroup => "job group",
            Self::Ledger => "ledger",
            Self::ManagedSecret => "secret",
            Self::NodePolicy => "node policy",
            Self::Pool => "pool",
            Self::PrivateNetwork => "private network",
            Self::Project => "project",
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
        .query_row(params![kind, request], |row| {
            Ok((
                row.get::<_, Option<ProjectId>>(0)?,
                row.get::<_, String>(1)?,
            ))
        })
        .optional()?;
    let Some((owner, record)) = row else {
        return Ok(None);
    };
    if let Some(project) = project
        && owner != Some(project)
    {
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

pub(crate) fn insert<T: Serialize + ?Sized>(
    connection: &Connection,
    project: Option<ProjectId>,
    kind: RequestKind,
    request: RequestId,
    receipt: &T,
) -> Result<()> {
    // Without a scope the record goes to `default`, as
    // `ControllerStore::project` says, so the receipt belongs there too.
    connection.prepare_cached(INSERT)?.execute(params![
        kind,
        request,
        project.unwrap_or(ProjectId::DEFAULT),
        records::encode(receipt)?
    ])?;
    Ok(())
}

pub(crate) fn count(connection: &Connection, kind: RequestKind) -> Result<u64> {
    records::count(connection, COUNT, [kind])
}

// Refuses a new request once the receipts of `kind`, with the `reserved`
// records that share their budget, reach `maximum`.
pub(crate) fn ensure_capacity(
    connection: &Connection,
    kind: RequestKind,
    reserved: u64,
    maximum: u64,
) -> Result<()> {
    if count(connection, kind)? + reserved >= maximum {
        return Err(StoreError::quota_exceeded(format!(
            "{} request history is full",
            kind.noun()
        )));
    }
    Ok(())
}
