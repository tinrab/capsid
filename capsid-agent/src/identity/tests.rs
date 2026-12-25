use std::{fs, os::unix::fs::symlink};

use super::*;

#[test]
fn test_managed_dns_replaces_a_symlink_without_modifying_its_target() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    fs::create_dir(temporary.path().join("etc"))?;
    fs::write(temporary.path().join("sentinel"), "unchanged")?;
    symlink("/sentinel", temporary.path().join("etc/resolv.conf"))?;
    ApplicationRoot::open(temporary.path())?.configure_dns()?;
    assert_eq!(
        fs::read_to_string(temporary.path().join("sentinel"))?,
        "unchanged"
    );
    assert!(!fs::symlink_metadata(temporary.path().join("etc/resolv.conf"))?.is_symlink());
    assert!(
        fs::read_to_string(temporary.path().join("etc/resolv.conf"))?
            .contains("nameserver 172.30.0.1")
    );
    Ok(())
}

#[test]
fn test_absolute_account_symlinks_remain_inside_the_application() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    fs::create_dir(temporary.path().join("etc"))?;
    fs::write(
        temporary.path().join("accounts"),
        "alice:x:1234:5678::/:/bin/sh\n",
    )?;
    symlink("/accounts", temporary.path().join("etc/passwd"))?;
    let root = ApplicationRoot::open(temporary.path())?;
    assert_eq!(root.resolve("alice")?.uid.as_raw(), 1234);
    fs::remove_file(temporary.path().join("etc/passwd"))?;
    symlink("/../../etc/passwd", temporary.path().join("etc/passwd"))?;
    assert!(root.resolve("root").is_err());
    assert_eq!(root.resolve("1234:5678")?.uid.as_raw(), 1234);
    Ok(())
}

#[test]
fn test_clone_machine_identity_replaces_the_leaf_without_modifying_links() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    fs::create_dir(temporary.path().join("etc"))?;
    fs::write(temporary.path().join("original"), b"prepared identity")?;
    fs::hard_link(
        temporary.path().join("original"),
        temporary.path().join("etc/machine-id"),
    )?;
    let root = ApplicationRoot::open(temporary.path())?;
    let attempt = AttemptId::new();
    root.write_machine_id(attempt)?;
    assert_eq!(
        fs::read_to_string(temporary.path().join("etc/machine-id"))?,
        format!("{}\n", attempt.as_uuid().simple())
    );
    assert_eq!(
        fs::read(temporary.path().join("original"))?,
        b"prepared identity"
    );
    fs::remove_file(temporary.path().join("etc/machine-id"))?;
    symlink("/original", temporary.path().join("etc/machine-id"))?;
    let clone = AttemptId::new();
    root.write_machine_id(clone)?;
    assert_eq!(
        fs::read(temporary.path().join("original"))?,
        b"prepared identity"
    );
    assert_eq!(
        fs::read_to_string(temporary.path().join("etc/machine-id"))?,
        format!("{}\n", clone.as_uuid().simple())
    );
    Ok(())
}
