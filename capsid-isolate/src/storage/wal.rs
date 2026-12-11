use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    mem,
    path::Path,
};

use capsid_core::IgnoreNotFound as _;
use capsid_protocol::durable::Page;

use crate::{conversion::to_usize, storage::StorageError};

// The layout of SQLite's write-ahead log (https://sqlite.org/fileformat.html,
// "The WAL File Format"): a 32-byte header, then frames of a 24-byte header
// and one page each.
const HEADER_BYTES: u64 = 32;

const FRAME_HEADER_BYTES: u64 = 24;

const MAGIC: [u32; 2] = [0x377f_0682, 0x377f_0683];

// The pages of the whole transactions in a log after an offset.
#[derive(Debug, Default)]
pub(crate) struct Frames {
    // Each page once, its last version, in page order.
    pub(crate) pages: Vec<Page>,

    // The database's length in pages after the last transaction.
    pub(crate) size_pages: u32,

    // Where the next read starts: after the last commit frame read.
    pub(crate) end: u64,
}

fn word(bytes: &[u8], at: usize) -> u32 {
    let mut word = [0; 4];
    word.copy_from_slice(&bytes[at..at + 4]);
    u32::from_be_bytes(word)
}

// The frames of the transactions committed after offset `from` of the log at
// `path`. A frame of a transaction not yet committed, or one left from
// before the log restarted, which carries other salts, ends the read.
pub(crate) fn read(path: &Path, from: u64, page_size: u32) -> Result<Frames, StorageError> {
    let unchanged = Frames {
        end: from,
        ..Frames::default()
    };
    let Some(file) = File::open(path).ignore_not_found()? else {
        return Ok(unchanged);
    };
    let length = file.metadata()?.len();
    if length < HEADER_BYTES {
        return Ok(unchanged);
    }

    let mut file = BufReader::new(file);
    let mut header = [0; 32];
    file.read_exact(&mut header)?;
    if !MAGIC.contains(&word(&header, 0)) {
        return Err(StorageError::LogHeader);
    }

    let found = word(&header, 8);
    if found != page_size {
        return Err(StorageError::PageSize {
            expected: page_size,
            found,
        });
    }

    let salts = &header[16..24];
    let page = to_usize(page_size, "page size")?;
    let frame = FRAME_HEADER_BYTES + u64::from(page_size);
    let mut at = from.max(HEADER_BYTES);
    file.seek(SeekFrom::Start(at))?;
    let mut committed = BTreeMap::new();
    let mut open = Vec::new();
    let mut result = unchanged;
    let mut frame_header = [0; 24];
    while at + frame <= length {
        file.read_exact(&mut frame_header)?;
        if &frame_header[8..16] != salts {
            break;
        }

        let mut data = vec![0; page];
        file.read_exact(&mut data)?;
        at += frame;
        open.push((word(&frame_header, 0), data));
        let size = word(&frame_header, 4);
        if size != 0 {
            committed.extend(mem::take(&mut open));
            result.size_pages = size;
            result.end = at;
        }
    }

    result.pages = committed
        .into_iter()
        .filter(|(number, _)| *number <= result.size_pages)
        .map(|(number, data)| Page { number, data })
        .collect();
    Ok(result)
}

#[cfg(test)]
mod tests {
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
            Err(StorageError::PageSize { found: 4096, .. })
        ));
        Ok(())
    }
}
