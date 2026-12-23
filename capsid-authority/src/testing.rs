use std::{path::Path, time::Duration};

use capsid_core::testing::Result;
use rusqlite::{Connection, backup::Backup};

const STEP_PAGES: i32 = 256;

const STEP_DELAY: Duration = Duration::from_millis(1);

pub fn save_database(source: &Connection, path: &Path) -> Result {
    let mut destination = Connection::open(path)?;
    Backup::new(source, &mut destination)?.run_to_completion(STEP_PAGES, STEP_DELAY, None)?;
    Ok(())
}

pub fn restore_database(saved: &Path, path: &Path) -> Result {
    save_database(&Connection::open(saved)?, path)
}
