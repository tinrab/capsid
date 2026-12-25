use std::{
    fs,
    io::Cursor,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    time::{Duration, SystemTime},
};

use capsid_core::testing::Result;
use capsid_file::{Durability, Root, Snapshot};

const BLOCK: usize = 512;

fn capture(directory: &Path, scratch: &Path) -> Result<Snapshot> {
    Ok(Snapshot::capture(&Root::open(directory)?, b"/.", scratch)?)
}

fn archive(snapshot: &Snapshot) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    snapshot.write_archive(&mut bytes)?;
    Ok(bytes)
}

fn write_tree(root: &Path, long: &str) -> Result<()> {
    fs::create_dir_all(root.join("lib/empty"))?;
    fs::write(root.join("main.py"), "print('hello')\n")?;
    fs::write(root.join("lib/util.py"), vec![b'x'; 3 * BLOCK + 7])?;
    fs::set_permissions(root.join("main.py"), fs::Permissions::from_mode(0o755))?;
    fs::set_permissions(root.join("lib/util.py"), fs::Permissions::from_mode(0o600))?;
    fs::create_dir(root.join(long))?;
    fs::write(root.join(long).join(long), "deep\n")?;
    symlink(format!("{long}/{long}"), root.join("link"))?;
    Ok(())
}

// A name past ustar's 100 bytes, so the archive needs PAX records.
fn long_name() -> String {
    "n".repeat(120)
}

#[test]
fn test_the_same_files_archive_to_the_same_bytes_and_read_back() -> Result<()> {
    let (first, second, scratch) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    let long = long_name();
    write_tree(first.path(), &long)?;
    write_tree(second.path(), &long)?;
    // Times and the source directory's place never reach the archive.
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    fs::File::open(second.path().join("main.py"))?.set_modified(old)?;
    let snapshot = capture(first.path(), scratch.path())?;
    let bytes = archive(&snapshot)?;
    assert_eq!(bytes.len() % BLOCK, 0);
    assert_eq!(bytes[bytes.len() - 2 * BLOCK..], [0; 2 * BLOCK]);
    assert_eq!(&bytes[..2], b"./");
    assert_eq!(
        capture(second.path(), scratch.path())?.archive_digest()?,
        snapshot.archive_digest()?
    );

    let (read, digest) = Snapshot::read_archive(&mut Cursor::new(&bytes), scratch.path())?;
    assert_eq!(digest, snapshot.archive_digest()?);
    assert_eq!(read.tree().entries, snapshot.tree().entries);
    let output = tempfile::tempdir()?;
    read.publish(
        &Root::open(output.path())?,
        b"/app",
        None,
        Durability::Synced,
    )?;
    let app = output.path().join("app");
    assert_eq!(fs::read(app.join("main.py"))?, b"print('hello')\n");
    assert_eq!(
        fs::metadata(app.join("lib/util.py"))?.permissions().mode() & 0o777,
        0o600
    );
    assert!(app.join("lib/empty").is_dir());
    assert_eq!(fs::read(app.join("link"))?, b"deep\n");
    Ok(())
}
