use std::{fs, io::Cursor, os::unix::ffi::OsStrExt, path::Path};

use cell_files::{Root, Snapshot};
use cell_model::{Category, bundle::Mount};
use cell_protocol::ContentDigest;

use super::*;
use crate::testing::Result;

fn stream(source: &Path, scratch: &Path) -> Result<(ContentDigest, Vec<u8>)> {
    let selected = source.join(".");
    let snapshot = Snapshot::capture(
        &Root::open(Path::new("/"))?,
        selected.as_os_str().as_bytes(),
        scratch,
    )?;
    let mut bytes = Vec::new();
    snapshot.send(&mut bytes)?;
    Ok((snapshot.tree().identity()?, bytes))
}

#[test]
fn test_bundles_are_stored_once_listed_checked_and_removed() -> Result {
    let (root, source) = (tempfile::tempdir()?, tempfile::tempdir()?);
    fs::write(source.path().join("main.py"), "print('hello')\n")?;
    fs::create_dir(source.path().join("lib"))?;
    fs::write(source.path().join("lib/util.py"), "VALUE = 1\n")?;
    let (id, bytes) = stream(source.path(), root.path())?;
    let stored = store(root.path(), &id, &mut Cursor::new(&bytes))?;
    assert_eq!(stored.id, id);
    assert_eq!(stored.size_bytes, bytes.len() as u64);
    // A second push of the same content keeps the stored stream.
    assert_eq!(store(root.path(), &id, &mut Cursor::new(&bytes))?, stored);
    assert_eq!(list(root.path())?, vec![stored]);
    let mount = Mount {
        bundle: id.clone(),
        target: "/app".into(),
    };
    check(root.path(), std::slice::from_ref(&mount))?;
    remove(root.path(), &id)?;
    assert!(list(root.path())?.is_empty());
    let error = check(root.path(), &[mount])
        .err()
        .ok_or("missing bundle was accepted")?;
    assert_eq!(error.category(), Category::NotFound);
    assert!(error.to_string().contains("cell bundle push"));
    Ok(())
}

#[test]
fn test_a_bundle_whose_content_differs_from_its_identity_is_rejected() -> Result {
    let (root, source) = (tempfile::tempdir()?, tempfile::tempdir()?);
    fs::write(source.path().join("main.py"), "print('hello')\n")?;
    let (_, bytes) = stream(source.path(), root.path())?;
    let other = ContentDigest::of(b"other");
    let error = store(root.path(), &other, &mut Cursor::new(&bytes))
        .err()
        .ok_or("mismatched bundle was stored")?;
    assert_eq!(error.category(), Category::InvalidInput);
    assert!(list(root.path())?.is_empty());
    Ok(())
}
