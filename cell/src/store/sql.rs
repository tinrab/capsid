use std::borrow::Cow;

use rusqlite::{Connection, Transaction, TransactionBehavior};

use cell_model::{
    AgentId, AttemptId, ClusterId, DiskStagingId, EgressGrantId, InstanceId, JobGroupId, JobRunId,
    LeaseId, LedgerId, NetworkId, NodeId, OperationId, PoolId, PreparationId, ReplicaId, RequestId,
    RevisionId, ServiceId, TemplateId, TransferId, VolumeId, WorkloadId, WorkspaceAttachmentId,
    WorkspaceGrantId, WorkspaceId,
};

pub trait Selector {
    fn selector(&self) -> Cow<'_, str>;
}

impl Selector for str {
    fn selector(&self) -> Cow<'_, str> {
        Cow::Borrowed(self)
    }
}

impl Selector for String {
    fn selector(&self) -> Cow<'_, str> {
        Cow::Borrowed(self)
    }
}

impl<T: Selector + ?Sized> Selector for &T {
    fn selector(&self) -> Cow<'_, str> {
        (**self).selector()
    }
}

macro_rules! identity_selector {
    ($($name:ident),+ $(,)?) => {$(
        impl Selector for $name {
            fn selector(&self) -> Cow<'_, str> {
                Cow::Owned(self.to_string())
            }
        }
    )+};
}

identity_selector!(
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
