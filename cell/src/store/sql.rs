use std::borrow::Cow;

use rusqlite::{
    Connection, ToSql, Transaction, TransactionBehavior,
    types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
};

use crate::domain::{
    AgentId, AttemptId, ClusterId, DiskStagingId, EgressGrantId, InstanceId, JobGroupId, JobRunId,
    LeaseId, LedgerId, NetworkId, NodeId, OperationId, PoolId, PreparationId, ReplicaId, RequestId,
    RevisionId, ServiceId, TemplateId, TransferId, VolumeId, WorkloadId, WorkspaceAttachmentId,
    WorkspaceGrantId, WorkspaceId,
};

pub trait Selector {
    fn selector(&self) -> Cow<'_, str>;
}

impl<T: AsRef<str> + ?Sized> Selector for T {
    fn selector(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.as_ref())
    }
}

pub(crate) trait Transactions {
    fn write(&mut self) -> rusqlite::Result<Transaction<'_>>;

    fn snapshot(&self) -> rusqlite::Result<Transaction<'_>>;
}

impl Transactions for Connection {
    fn write(&mut self) -> rusqlite::Result<Transaction<'_>> {
        self.transaction_with_behavior(TransactionBehavior::Immediate)
    }

    fn snapshot(&self) -> rusqlite::Result<Transaction<'_>> {
        self.unchecked_transaction()
    }
}

macro_rules! sql_identity {
    ($($name:ident),+ $(,)?) => {$(
        impl Selector for $name {
            fn selector(&self) -> Cow<'_, str> {
                Cow::Owned(self.to_string())
            }
        }

        impl ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
                Ok(ToSqlOutput::from(self.to_string()))
            }
        }

        impl FromSql for $name {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                value
                    .as_str()?
                    .parse()
                    .map_err(|error| FromSqlError::Other(Box::new(error)))
            }
        }
    )+};
}

sql_identity!(
    AgentId,
    AttemptId,
    ClusterId,
    DiskStagingId,
    EgressGrantId,
    InstanceId,
    JobGroupId,
    JobRunId,
    LeaseId,
    LedgerId,
    NetworkId,
    NodeId,
    OperationId,
    PoolId,
    PreparationId,
    ReplicaId,
    RequestId,
    RevisionId,
    ServiceId,
    TemplateId,
    TransferId,
    VolumeId,
    WorkloadId,
    WorkspaceAttachmentId,
    WorkspaceGrantId,
    WorkspaceId,
);
