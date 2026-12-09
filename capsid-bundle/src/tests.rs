use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Cursor,
    os::unix::ffi::OsStrExt,
    path::Path,
    slice,
    time::{Duration, SystemTime},
};

use capsid_core::{Category, testing::Result};
use capsid_file::{Root, Snapshot};
use capsid_host::{STAGING_GRACE, StateRoot};
use capsid_model::bundle::Mount;
use capsid_protocol::ContentDigest;

use crate::{check, remove, store, sweep};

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
fn test_bundles_are_stored_once_checked_and_removed() -> Result {
    let (root, source) = (tempfile::tempdir()?, tempfile::tempdir()?);
    fs::write(source.path().join("main.py"), "print('hello')\n")?;
    fs::create_dir(source.path().join("lib"))?;
    fs::write(source.path().join("lib/util.py"), "VALUE = 1\n")?;
    let (id, bytes) = stream(source.path(), root.path())?;
    let stored = store(&StateRoot::new(root.path()), &id, &mut Cursor::new(&bytes))?;
    assert_eq!(stored.id, id);
    assert_eq!(stored.size_bytes, capsid_core::len_u64(bytes.len()));
    // A second push of the same content keeps the stored stream.
    assert_eq!(
        store(&StateRoot::new(root.path()), &id, &mut Cursor::new(&bytes))?,
        stored
    );
    let mount = Mount {
        bundle: id.clone(),
        target: "/app".into(),
    };
    check(&StateRoot::new(root.path()), slice::from_ref(&mount))?;
    remove(&StateRoot::new(root.path()), &id)?;
    // Removing a bundle this node no longer holds is not an error.
    remove(&StateRoot::new(root.path()), &id)?;
    let error = check(&StateRoot::new(root.path()), &[mount])
        .err()
        .ok_or("missing bundle was accepted")?;
    assert_eq!(error.category(), Category::NotFound);
    assert!(error.to_string().contains("capsid bundle push"));
    Ok(())
}

// A push is what grants a project a bundle, so a push of a stored digest
// without its content, or with other content, is refused.
#[test]
fn test_pushing_a_stored_digest_still_needs_its_content() -> Result {
    let (root, source, other) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    fs::write(source.path().join("main.py"), "print('hello')\n")?;
    fs::write(other.path().join("main.py"), "print('other')\n")?;
    let (id, bytes) = stream(source.path(), root.path())?;
    let (_, other_bytes) = stream(other.path(), root.path())?;
    store(&StateRoot::new(root.path()), &id, &mut Cursor::new(&bytes))?;
    assert!(
        store(
            &StateRoot::new(root.path()),
            &id,
            &mut Cursor::new(Vec::new())
        )
        .is_err()
    );
    let error = store(
        &StateRoot::new(root.path()),
        &id,
        &mut Cursor::new(&other_bytes),
    )
    .err()
    .ok_or("other content was accepted under a stored digest")?;
    assert_eq!(error.category(), Category::InvalidInput);
    Ok(())
}

#[test]
fn test_a_sweep_removes_only_old_unreferenced_bundles() -> Result {
    let root = tempfile::tempdir()?;
    fs::create_dir(StateRoot::new(root.path()).bundles())?;
    let old = SystemTime::now() - STAGING_GRACE - Duration::from_secs(1);
    let digest = |byte: char| ContentDigest::from_hex(&byte.to_string().repeat(64));
    let (kept, swept, fresh) = (digest('a')?, digest('b')?, digest('c')?);
    for id in [&kept, &swept, &fresh] {
        fs::write(StateRoot::new(root.path()).bundle(id), b"stream")?;
    }
    fs::write(
        StateRoot::new(root.path()).bundles().join("staging"),
        b"partial",
    )?;
    for path in [
        StateRoot::new(root.path()).bundle(&kept),
        StateRoot::new(root.path()).bundle(&swept),
        StateRoot::new(root.path()).bundles().join("staging"),
    ] {
        File::options().write(true).open(path)?.set_modified(old)?;
    }

    let referenced = BTreeSet::from([kept.clone()]);
    assert_eq!(sweep(&StateRoot::new(root.path()), &referenced)?, 1);
    assert!(StateRoot::new(root.path()).bundle(&kept).is_file());
    assert!(!StateRoot::new(root.path()).bundle(&swept).exists());
    assert!(StateRoot::new(root.path()).bundle(&fresh).is_file());
    assert!(
        StateRoot::new(root.path())
            .bundles()
            .join("staging")
            .is_file()
    );
    Ok(())
}

#[test]
fn test_a_bundle_whose_content_differs_from_its_identity_is_rejected() -> Result {
    let (root, source) = (tempfile::tempdir()?, tempfile::tempdir()?);
    fs::write(source.path().join("main.py"), "print('hello')\n")?;
    let (_, bytes) = stream(source.path(), root.path())?;
    let other = ContentDigest::of(b"other");
    let error = store(
        &StateRoot::new(root.path()),
        &other,
        &mut Cursor::new(&bytes),
    )
    .err()
    .ok_or("mismatched bundle was stored")?;
    assert_eq!(error.category(), Category::InvalidInput);
    assert!(!StateRoot::new(root.path()).bundle(&other).exists());
    Ok(())
}
