use std::{
    ffi::OsString,
    fs,
    io::Cursor,
    os::unix::{
        ffi::OsStringExt,
        fs::{PermissionsExt, symlink},
    },
    path::Path,
    time::{Duration, SystemTime},
};

use capsid_core::testing::Result;
use capsid_file::{Durability, Node, Root, Snapshot};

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

#[test]
fn test_names_that_are_not_utf8_cannot_be_archived() -> Result<()> {
    let (source, scratch) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let raw = OsString::from_vec(b"name-\xff".to_vec());
    fs::write(source.path().join(&raw), b"opaque")?;
    let snapshot = capture(source.path(), scratch.path())?;
    let error = snapshot
        .write_archive(&mut Vec::new())
        .err()
        .ok_or("a non-UTF-8 name was archived")?;
    assert!(error.to_string().contains("UTF-8"), "{error}");
    Ok(())
}

#[test]
fn test_a_tar_that_does_not_write_back_to_the_same_bytes_is_refused() -> Result<()> {
    let (source, scratch) = (tempfile::tempdir()?, tempfile::tempdir()?);
    write_tree(source.path(), &long_name())?;
    let bytes = archive(&capture(source.path(), scratch.path())?)?;
    let refused = |bytes: Vec<u8>| -> Result<bool> {
        Ok(Snapshot::read_archive(&mut Cursor::new(bytes), scratch.path()).is_err())
    };

    let mut trailing = bytes.clone();
    trailing.extend([0; BLOCK]);
    assert!(refused(trailing)?, "a third zero block was accepted");

    // A nonzero mtime on the root entry, with a checksum that matches it.
    let mut dated = bytes.clone();
    dated[136..147].copy_from_slice(b"00000000001");
    reseal(&mut dated[..BLOCK]);
    assert!(refused(dated)?, "an mtime was accepted");

    let mut cut = bytes.clone();
    cut.truncate(bytes.len() - BLOCK);
    assert!(refused(cut)?, "a tar without its end was accepted");

    assert!(!refused(bytes)?);
    Ok(())
}

#[test]
fn test_entries_out_of_capture_order_are_refused() -> Result<()> {
    let (source, scratch) = (tempfile::tempdir()?, tempfile::tempdir()?);
    fs::write(source.path().join("a"), b"first")?;
    fs::write(source.path().join("b"), b"second")?;
    let snapshot = capture(source.path(), scratch.path())?;
    assert!(matches!(snapshot.tree().entries[1].node, Node::File { .. }));
    let bytes = archive(&snapshot)?;
    // Each file is a header and one data block after the root's header.
    let (a, b) = (BLOCK..3 * BLOCK, 3 * BLOCK..5 * BLOCK);
    let mut swapped = bytes[..BLOCK].to_vec();
    swapped.extend_from_slice(&bytes[b]);
    swapped.extend_from_slice(&bytes[a]);
    swapped.extend_from_slice(&bytes[5 * BLOCK..]);
    assert!(Snapshot::read_archive(&mut Cursor::new(swapped), scratch.path()).is_err());
    Ok(())
}

fn reseal(header: &mut [u8]) {
    header[148..156].fill(b' ');
    let sum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
    header[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
}
