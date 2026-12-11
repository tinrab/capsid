mod conversion;
mod database;
mod error;
mod wal;

use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_core::IgnoreNotFound as _;
pub use database::{Database, Meta, Rows};
use error::Result;
pub use error::StorageError;
pub use rusqlite::types::Value;
pub use wal::Frames;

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
