mod database;
mod wal;

use std::{
    future::Future,
    io,
    path::{Path, PathBuf},
    pin::Pin,
};

use capsid_protocol::{
    DurableClassId,
    durable::{Commit, MAX_COMMIT_BYTES, ObjectQuery},
};
pub(crate) use database::{Database, Meta, Rows};
use rusqlite::ErrorCode;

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

    #[error("the worker did not answer")]
    Failed(#[source] Error),

    #[error("the commit was not durable in time")]
    TimedOut,

    #[error("the worker acknowledged sequence {acknowledged} for commit {sent}")]
    Mismatch { sent: u64, acknowledged: u64 },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StorageError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),

    #[error("the durable's database file could not be used")]
    Io(#[from] io::Error),

    #[error(transparent)]
    Host(#[from] Error),

    #[error(
        "the transaction wrote {bytes} bytes of pages, more than the {MAX_COMMIT_BYTES} one commit carries"
    )]
    TooLarge { bytes: u64 },

    #[error("the write-ahead log has a page size of {found}, not {expected}")]
    PageSize { expected: u32, found: u32 },

    #[error("the write-ahead log does not start with SQLite's header")]
    LogHeader,

    #[error("SQLite left journal mode {0}, not wal")]
    JournalMode(String),

    #[error("the durable's storage is not open")]
    Closed,
}

impl StorageError {
    // Errors after which the object's database can't be trusted: SQLite
    // rolled the transaction back on its own (workerd treats SQLITE_FULL,
    // SQLITE_IOERR, SQLITE_NOMEM, and SQLITE_INTERRUPT so), or the runtime's
    // own bookkeeping failed.
    pub(crate) fn is_critical(&self) -> bool {
        match self {
            Self::Sqlite(rusqlite::Error::SqliteFailure(failure, _)) => matches!(
                failure.code,
                ErrorCode::DiskFull
                    | ErrorCode::SystemIoFailure
                    | ErrorCode::OutOfMemory
                    | ErrorCode::OperationInterrupted
            ),
            Self::Sqlite(_) | Self::Closed => false,
            Self::Io(_)
            | Self::Host(_)
            | Self::TooLarge { .. }
            | Self::PageSize { .. }
            | Self::LogHeader
            | Self::JournalMode(_) => true,
        }
    }
}

// The database file of an object and the files SQLite keeps beside it.
pub(crate) fn files(path: &Path) -> [PathBuf; 3] {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let mut shared = path.as_os_str().to_owned();
    shared.push("-shm");
    [path.to_owned(), wal.into(), shared.into()]
}
