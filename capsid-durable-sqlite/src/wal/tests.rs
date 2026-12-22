use std::{
    fs::{self, OpenOptions},
    io::Write,
};

use capsid_core::testing::Result;
use rusqlite::Connection;

use super::*;

const PAGE_SIZE: u32 = 4096;

fn open(path: &Path) -> Result<Connection> {
    let connection = Connection::open(path)?;
    connection.pragma_update(None, "page_size", PAGE_SIZE)?;
    connection.pragma_update(None, "journal_mode", "wal")?;
    connection.pragma_update(None, "wal_autocheckpoint", 0)?;
    Ok(connection)
}

// Writes each page at its place in a copy of the database, then cuts the
// copy to the database's length, as a replica applies a commit.
fn apply(copy: &Path, frames: &Frames) -> Result {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(copy)?;
    for page in &frames.pages {
        file.seek(SeekFrom::Start(
            u64::from(page.number - 1) * u64::from(PAGE_SIZE),
        ))?;
        file.write_all(&page.data)?;
    }
    file.set_len(u64::from(frames.size_pages) * u64::from(PAGE_SIZE))?;
    Ok(())
}

fn rows(path: &Path) -> Result<Vec<(i64, String)>> {
    let connection = Connection::open(path)?;
    let check: String = connection.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
    assert_eq!(check, "ok");
    let mut statement = connection.prepare("SELECT k, v FROM t ORDER BY k")?;
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

#[test]
fn test_frames_of_each_commit_rebuild_the_database_across_a_checkpoint() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("object.db");
    let wal = directory.path().join("object.db-wal");
    let copy = directory.path().join("copy.db");
    let connection = open(&path)?;
    connection.execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")?;
    let mut shipped = read(&wal, 0, PAGE_SIZE)?;
    apply(&copy, &shipped)?;
    for round in 0..30_i64 {
        connection.execute_batch("BEGIN")?;
        for row in 0..10 {
            connection.execute(
                "INSERT OR REPLACE INTO t VALUES (?1, ?2)",
                (round * 7 + row, "x".repeat(300)),
            )?;
        }
        connection.execute_batch("COMMIT")?;
        shipped = read(&wal, shipped.end, PAGE_SIZE)?;
        assert_ne!(shipped.pages.len(), 0);
        apply(&copy, &shipped)?;
        if round == 15 {
            connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
            assert_eq!(fs::metadata(&wal)?.len(), 0);
            shipped.end = 0;
        }
    }
    assert_eq!(rows(&copy)?, rows(&path)?);
    Ok(())
}

#[test]
fn test_an_open_transaction_and_a_missing_log_read_nothing() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("object.db");
    let wal = directory.path().join("object.db-wal");
    let missing = read(&wal, 0, PAGE_SIZE)?;
    assert_eq!(missing.pages.len(), 0);
    assert_eq!(missing.end, 0);

    let connection = open(&path)?;
    connection.execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")?;
    let first = read(&wal, 0, PAGE_SIZE)?;
    assert!(first.size_pages >= 2);
    // A transaction large enough to spill frames to the log before it
    // commits.
    connection.pragma_update(None, "cache_size", 2)?;
    connection.execute_batch("BEGIN")?;
    for row in 0..200_i64 {
        connection.execute("INSERT INTO t VALUES (?1, ?2)", (row, "y".repeat(500)))?;
    }
    assert!(fs::metadata(&wal)?.len() > first.end);
    let open = read(&wal, first.end, PAGE_SIZE)?;
    assert_eq!(open.pages.len(), 0);
    assert_eq!(open.end, first.end);
    connection.execute_batch("COMMIT")?;
    let committed = read(&wal, first.end, PAGE_SIZE)?;
    assert!(committed.end > first.end);
    assert!(
        committed
            .pages
            .windows(2)
            .all(|pair| pair[0].number < pair[1].number)
    );

    assert!(matches!(
        read(&wal, 0, 1024),
        Err(Error::PageSize { found: 4096, .. })
    ));
    Ok(())
}
