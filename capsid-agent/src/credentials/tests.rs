use std::{collections::BTreeMap, fs, num::NonZeroU64, os::unix::fs::MetadataExt};

use capsid_protocol::{
    Signal,
    secrets::{Delivery, SecretValue, SecretValues},
};
use nix::unistd::{Gid, Uid};

use super::*;
use crate::credentials::{renewal::renew_after, secrets::changes};

fn delivery(environment: &[(&str, &str)], files: &[(&str, &str)]) -> Result<Delivery> {
    let bindings = |pairs: &[(&str, &str)]| -> Result<BTreeMap<String, _>> {
        pairs
            .iter()
            .map(|(name, binding)| Ok(((*name).to_owned(), binding.parse()?)))
            .collect()
    };
    Ok(Delivery {
        environment: bindings(environment)?,
        files: bindings(files)?,
    })
}

fn values(pairs: &[(&str, u64, &[u8])]) -> SecretValues {
    SecretValues {
        values: pairs
            .iter()
            .map(|(selector, revision, value)| {
                (
                    (*selector).to_owned(),
                    SecretValue {
                        revision: NonZeroU64::new(*revision).unwrap_or(NonZeroU64::MIN),
                        value: value.to_vec(),
                    },
                )
            })
            .collect(),
    }
}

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

#[test]
fn test_the_first_reply_sets_the_environment_and_every_file() -> Result<()> {
    let delivery = delivery(
        &[("TOKEN", "api-token"), ("PINNED", "api-token@1")],
        &[("config.json", "config:SIGHUP")],
    )?;
    let reply = values(&[
        ("api-token", 2, b"new"),
        ("api-token@1", 1, b"old"),
        ("config", 1, b"{}"),
    ]);
    let first = changes(&delivery, &reply, true)?;
    assert_eq!(first.environment["TOKEN"], "new");
    assert_eq!(first.environment["PINNED"], "old");
    assert_eq!(first.files, vec![("config.json", b"{}".as_slice())]);
    assert!(first.signals.is_empty());

    let partial = values(&[("api-token", 2, b"new")]);
    assert!(changes(&delivery, &partial, true).is_err());
    let binary = values(&[
        ("api-token", 2, b"\0"),
        ("api-token@1", 1, b"old"),
        ("config", 1, b"{}"),
    ]);
    assert!(changes(&delivery, &binary, true).is_err());
    Ok(())
}

#[test]
fn test_a_later_revision_rewrites_files_and_signals_once() -> Result<()> {
    let delivery = delivery(
        &[("TOKEN", "config")],
        &[
            ("a.json", "config:SIGHUP"),
            ("b.json", "config:HUP"),
            ("c.json", "other"),
        ],
    )?;
    let reply = values(&[("config", 3, b"{\"v\":3}")]);
    let later = changes(&delivery, &reply, false)?;
    assert!(later.environment.is_empty());
    assert_eq!(
        later
            .files
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>(),
        vec!["a.json", "b.json"]
    );
    assert_eq!(later.signals, vec!["SIGHUP".parse::<Signal>()?]);
    Ok(())
}
