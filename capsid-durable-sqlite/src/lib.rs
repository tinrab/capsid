mod database;
mod wal;

use std::{
    fs, io,
    path::{Path, PathBuf},
};

use capsid_core::IgnoreNotFound as _;
use capsid_protocol::durable::MAX_COMMIT_BYTES;
pub use database::{Database, Meta, Rows};
use rusqlite::ErrorCode;
pub use rusqlite::types::Value;
pub use wal::Frames;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),

    #[error("the durable's database file could not be used")]
    Io(#[from] io::Error),

    #[error("{0} is out of range")]
    OutOfRange(String),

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
    fn out_of_range(name: &str) -> Self {
        Self::OutOfRange(name.to_owned())
    }

    // The database reached its storage limit, or one commit would carry more
    // than a commit may.
    pub fn is_full(&self) -> bool {
        match self {
            Self::Sqlite(rusqlite::Error::SqliteFailure(failure, _)) => {
                failure.code == ErrorCode::DiskFull
            }
            Self::TooLarge { .. } => true,
            _ => false,
        }
    }

    // Errors after which the object's database can't be trusted: SQLite
    // rolled the transaction back on its own (workerd treats SQLITE_FULL,
    // SQLITE_IOERR, SQLITE_NOMEM, and SQLITE_INTERRUPT so), or the runtime's
    // own bookkeeping failed.
    pub fn is_critical(&self) -> bool {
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
            | Self::OutOfRange(_)
            | Self::TooLarge { .. }
            | Self::PageSize { .. }
            | Self::LogHeader
            | Self::JournalMode(_) => true,
        }
    }
}

capsid_core::checked_conversions!(StorageError { to_i32 -> i32, to_usize -> usize });

// The database file of an object and the files SQLite keeps beside it.
pub fn files(path: &Path) -> [PathBuf; 3] {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let mut shared = path.as_os_str().to_owned();
    shared.push("-shm");
    [path.to_owned(), wal.into(), shared.into()]
}

// Removes an object's database and the files beside it.
pub fn discard(path: &Path) -> Result<(), StorageError> {
    for file in files(path) {
        fs::remove_file(&file).ignore_not_found()?;
    }
    Ok(())
}
