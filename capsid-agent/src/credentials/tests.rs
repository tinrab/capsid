use std::{fs, os::unix::fs::MetadataExt};

use rustix::process::{getgid, getuid};

use super::*;

#[test]
fn test_a_delivery_says_what_it_waits_for_until_it_has_a_value() {
    let delivered = Delivered::new("waiting for secrets");
    assert_eq!(delivered.pending().as_deref(), Some("waiting for secrets"));
    delivered.failed("secrets", &Error::busy("the host is away"));
    assert_eq!(
        delivered.pending().as_deref(),
        Some("secrets: the host is away")
    );
    delivered.deliver(7);
    assert_eq!((delivered.pending(), delivered.value()), (None, Some(7)));
}

#[test]
fn test_files_are_replaced_whole_and_readable_only_by_their_owner() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let handle = File::open(directory.path())?;
    let owner = Identity {
        uid: getuid(),
        gid: getgid(),
        groups: Vec::new(),
    };
    replace(&handle, "aws.jwt", b"first", &owner)?;
    replace(&handle, "aws.jwt", b"second", &owner)?;
    let path = directory.path().join("aws.jwt");
    assert_eq!(fs::read(&path)?, b"second");
    let metadata = fs::metadata(&path)?;
    assert_eq!(metadata.mode() & 0o777, FILE_MODE);
    assert_eq!(
        (metadata.uid(), metadata.gid()),
        (owner.uid.as_raw(), owner.gid.as_raw())
    );
    assert_eq!(fs::read_dir(directory.path())?.count(), 1);
    Ok(())
}
