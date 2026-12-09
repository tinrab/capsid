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
fn test_managed_dns_preserves_other_files_linked_to_the_original_resolver() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    fs::create_dir(temporary.path().join("etc"))?;
    fs::write(temporary.path().join("sentinel"), "unchanged")?;
    fs::hard_link(
        temporary.path().join("sentinel"),
        temporary.path().join("etc/resolv.conf"),
    )?;
    ApplicationRoot::open(temporary.path())?.configure_dns()?;
    assert_eq!(
        fs::read_to_string(temporary.path().join("sentinel"))?,
        "unchanged"
    );
    Ok(())
}

#[test]
fn test_resolves_image_accounts_and_explicit_group_removes_supplementary_membership() -> Result<()>
{
    let temporary = tempfile::tempdir()?;
    fs::create_dir(temporary.path().join("etc"))?;
    fs::write(
        temporary.path().join("etc/passwd"),
        "alice:x:1001:1002::/workspace:/bin/sh\n",
    )?;
    fs::write(
        temporary.path().join("etc/group"),
        "app:x:1002:\nextra:x:1003:alice\n",
    )?;
    let root = ApplicationRoot::open(temporary.path())?;
    let identity = root.resolve("alice")?;
    assert_eq!((identity.uid.as_raw(), identity.gid.as_raw()), (1001, 1002));
    assert_eq!(identity.groups, [Gid::from_raw(1003)]);
    assert_eq!(root.resolve("1001")?.groups, identity.groups);
    assert_eq!(root.resolve("alice:extra")?.groups, [] as [Gid; 0]);
    assert_eq!(root.resolve("1234:app")?.gid.as_raw(), 1002);
    assert!(root.resolve("missing").is_err());
    assert!(root.resolve("alice:missing").is_err());
    assert!(root.resolve("4294967295:1").is_err());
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
fn test_a_missing_or_empty_machine_identity_is_written_and_a_present_one_kept() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    let root = ApplicationRoot::open(temporary.path())?;
    let first = AttemptId::new();
    root.ensure_machine_id(first)?;
    let path = temporary.path().join("etc/machine-id");
    let written = format!("{}\n", first.as_uuid().simple());
    assert_eq!(fs::read_to_string(&path)?, written);
    root.ensure_machine_id(AttemptId::new())?;
    assert_eq!(fs::read_to_string(&path)?, written);
    fs::remove_file(&path)?;
    fs::write(&path, b"")?;
    let second = AttemptId::new();
    root.ensure_machine_id(second)?;
    assert_eq!(
        fs::read_to_string(&path)?,
        format!("{}\n", second.as_uuid().simple())
    );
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
