use std::{path::Path, time::Duration};

use capsid_core::testing::Result;
use rusqlite::{Connection, backup::Backup};

pub fn save_database(source: &Connection, path: &Path) -> Result {
    let mut destination = Connection::open(path)?;
    Backup::new(source, &mut destination)?.run_to_completion(
        256,
        Duration::from_millis(1),
        None,
    )?;
    Ok(())
}

pub fn restore_database(saved: &Path, path: &Path) -> Result {
    save_database(&Connection::open(saved)?, path)
}
