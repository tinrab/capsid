use cell_model::RequestId;
use rusqlite::{
    Connection, ToSql, params,
    types::{ToSqlOutput, ValueRef},
};
use serde::{Serialize, de::DeserializeOwned};

use super::{StoreError, records};

const SELECT: &str = "SELECT record FROM requests WHERE kind=?1 AND request=?2";

const INSERT: &str = "INSERT INTO requests (kind, request, record) VALUES (?1, ?2, ?3)";

const COUNT: &str = "SELECT COUNT(*) FROM requests WHERE kind=?1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

pub(crate) fn get<T: DeserializeOwned>(
    connection: &Connection,
    kind: RequestKind,
    request: RequestId,
) -> Result<Option<T>, StoreError> {
    records::get(connection, SELECT, params![kind, request])
}

pub(crate) fn replay<R: DeserializeOwned, T>(
    connection: &Connection,
    kind: RequestKind,
    request: RequestId,
    select: impl FnOnce(R) -> Option<T>,
) -> Result<Option<T>, StoreError> {
    match get(connection, kind, request)? {
        None => Ok(None),
        Some(receipt) => select(receipt).map(Some).ok_or_else(|| kind.reused()),
    }
}

pub(crate) fn insert<T: Serialize + ?Sized>(
    connection: &Connection,
    kind: RequestKind,
    request: RequestId,
    receipt: &T,
) -> Result<(), StoreError> {
    connection.prepare_cached(INSERT)?.execute(params![
        kind,
        request,
        records::encode(receipt)?
    ])?;
    Ok(())
}

pub(crate) fn count(connection: &Connection, kind: RequestKind) -> Result<u64, StoreError> {
    records::count(connection, COUNT, [kind])
}
