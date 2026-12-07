use std::{fs, os::unix::fs::MetadataExt};

use nix::unistd::{Gid, Uid};

use super::*;

#[test]
fn test_renewal_comes_at_half_the_remaining_lifetime() {
    assert_eq!(renew_after(1_000, 601_000), Duration::from_secs(300));
    assert_eq!(renew_after(1_000, 1_000), RETRY);
    assert_eq!(renew_after(5_000, 1_000), RETRY);
}

#[test]
fn test_replies_parse_with_a_length_or_to_their_end() -> Result<()> {
    let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}extra";
    assert_eq!(parse_reply(reply)?, (200, b"{}".as_slice()));
    let closed = b"HTTP/1.1 409 Conflict\r\n\r\n{\"error\":\"no\"}";
    assert_eq!(parse_reply(closed)?.0, 409);
    assert!(parse_reply(b"HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\n{}").is_err());
    assert!(parse_reply(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n").is_err());
    assert!(parse_reply(b"HTTP/1.1 200 OK\r\n").is_err());
    Ok(())
}

#[test]
fn test_files_are_replaced_whole_and_readable_only_by_their_owner() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let handle = File::open(directory.path())?;
    let owner = Identity {
        uid: Uid::current(),
        gid: Gid::current(),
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
