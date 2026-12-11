use std::{future::Future, pin::Pin};

pub(crate) use capsid_durable_sqlite::{
    Database, Error as StorageError, Meta, Rows, Value, discard, files,
};
use capsid_protocol::{
    DurableClassId,
    durable::{Commit, ObjectQuery},
};

use crate::error::Error;

pub(crate) type Pending<T> = Pin<Box<dyn Future<Output = T>>>;

// Where an object's commits go and where its database comes from when the
// host has no copy: the worker through the guest API, or memory in tests.
pub(crate) trait Committer: Send + Sync {
    // The sequence the worker acknowledged once the commit is durable.
    fn commit(&self, commit: Commit) -> Pending<Result<u64, CommitError>>;

    // The object's database file and the sequence of its last commit, or
    // none when the object has stored nothing yet.
    fn load(
        &self,
        class: DurableClassId,
        key: &str,
        query: ObjectQuery,
    ) -> Pending<Result<Option<Stored>, CommitError>>;
}

pub(crate) struct Stored {
    pub(crate) data: Vec<u8>,

    pub(crate) sequence: u64,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CommitError {
    // The worker holds a newer generation of the shard, or no longer owns it.
    #[error("the worker refused the commit: {0}")]
    Refused(String),

    // The commit would grow the object while its project's durables are
    // over their quota.
    #[error("{0}")]
    Full(String),

    #[error("the worker did not answer")]
    Failed(#[source] Error),

    #[error("the commit was not durable in time")]
    TimedOut,

    #[error("the worker acknowledged sequence {acknowledged} for commit {sent}")]
    Mismatch { sent: u64, acknowledged: u64 },
}
