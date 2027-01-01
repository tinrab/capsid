use std::{io, result};

use capsid_core::{Categorized, Category, Failure};
use capsid_protocol::durable::MAX_COMMIT_BYTES;
use rusqlite::ErrorCode;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),

    #[error("the durable's database file could not be used")]
    Io(#[from] io::Error),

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

    #[error("the statement ran past its time limit")]
    Stopped,
}

pub type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!();

    // A full database is out of room; SQL that SQLite refused is the
    // caller's mistake; the rest is the runtime's.
    pub fn category(&self) -> Category {
        if self.is_full() {
            return Category::StorageFull;
        }

        match self {
            Self::Failure(failure) => failure.category(),
            Self::Sqlite(_) if !self.is_critical() => Category::InvalidInput,
            Self::Stopped => Category::TimedOut,
            Self::Sqlite(_)
            | Self::Io(_)
            | Self::Closed
            | Self::TooLarge { .. }
            | Self::PageSize { .. }
            | Self::LogHeader
            | Self::JournalMode(_) => Category::Internal,
        }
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

    pub(crate) fn is_interrupted(&self) -> bool {
        matches!(
            self,
            Self::Sqlite(rusqlite::Error::SqliteFailure(failure, _))
                if failure.code == ErrorCode::OperationInterrupted
        )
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
            Self::Failure(_)
            | Self::Io(_)
            | Self::TooLarge { .. }
            | Self::PageSize { .. }
            | Self::LogHeader
            | Self::JournalMode(_)
            | Self::Stopped => true,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
