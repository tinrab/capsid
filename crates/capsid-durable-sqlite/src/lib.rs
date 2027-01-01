mod conversion;
mod database;
mod error;
pub mod wal;

use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_core::{IgnoreNotFound as _, retry::Backoff, units::HOUR_MS};
pub use database::{Database, Meta, Rows};
pub use error::{Error, Result};
pub use rusqlite::types::Value;

// The waits of a failed alarm before its tries, which go on until one succeeds
// or the application sets another alarm.
const ALARM_RETRY_DELAY: Duration = Duration::from_secs(2);

const MAX_ALARM_RETRY_DELAY: Duration = Duration::from_millis(HOUR_MS);

pub const fn alarm_backoff() -> Backoff {
    Backoff::new(ALARM_RETRY_DELAY, MAX_ALARM_RETRY_DELAY)
}

// The database file of an object and the files SQLite keeps beside it.
pub fn files(path: &Path) -> [PathBuf; 3] {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let mut shared = path.as_os_str().to_owned();
    shared.push("-shm");
    [path.to_owned(), wal.into(), shared.into()]
}

// Removes an object's database and the files beside it.
pub fn discard(path: &Path) -> Result<()> {
    for file in files(path) {
        fs::remove_file(&file).ignore_not_found()?;
    }
    Ok(())
}
