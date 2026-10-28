//! Exclusive, durable replacement of an explicitly selected transport key.

use std::io;
use std::os::unix::fs::PermissionsExt as _;

use cell_p2p::{Identity, IdentityStore, PeerId};

#[test]
fn test_identity_replacement_checks_expected_key_and_keeps_private_permissions() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("active");
    let old = Identity::create(&directory)?;
    let new = Identity::create(&root.path().join("replacement"))?;
    let mut store = IdentityStore::open(&directory)?;
    assert!(store.replace(PeerId::random(), &new).is_err());
    assert_eq!(Identity::load(&directory)?.peer_id(), old.peer_id());
    store.replace(old.peer_id(), &new)?;
    store.replace(old.peer_id(), &new)?;
    let installed = Identity::load(&directory)?;
    assert_eq!(installed.peer_id(), new.peer_id());
    let message = b"replacement-possession";
    Identity::verify(
        new.peer_id(),
        &new.public_key(),
        message,
        &installed.sign(message)?,
    )?;
    assert_eq!(
        std::fs::metadata(directory.join("identity.json"))?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert!(
        !std::fs::read_dir(&directory)?
            .filter_map(Result::ok)
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
    );
    Ok(())
}

#[test]
fn test_identity_store_uses_the_same_exclusive_lock_as_the_private_api() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("identity");
    Identity::create(&directory)?;
    let first = IdentityStore::open(&directory)?;
    assert!(IdentityStore::open(&directory).is_err());
    drop(first);
    drop(IdentityStore::open(&directory)?);
    Ok(())
}
