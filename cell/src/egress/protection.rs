//! Role-owned destination protection shared with networking helpers.

use crate::versions;
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io;
use std::net::Ipv4Addr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use serde::{Deserialize, Serialize};

const MAX_ADDRESSES: usize = 1024;
const SNAPSHOT: &str = "network-protected.json";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u32,
    addresses: BTreeSet<Ipv4Addr>,
}

pub(super) fn read(root: &Path) -> io::Result<BTreeSet<Ipv4Addr>> {
    let snapshot: Snapshot = crate::cluster::private_read(&root.join(SNAPSHOT))?;
    if snapshot.version != versions::STATE || snapshot.addresses.len() > MAX_ADDRESSES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid node protection snapshot",
        ));
    }
    Ok(snapshot.addresses)
}

pub(super) fn read_optional(root: &Path) -> io::Result<BTreeSet<Ipv4Addr>> {
    match read(root) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(BTreeSet::new()),
        result => result,
    }
}

pub(super) fn lock(root: &Path) -> io::Result<File> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(root.join("network-protected.lock"))?;
    if !lock.metadata()?.is_file() {
        return Err(io::Error::other(
            "node protection lock must be a regular file",
        ));
    }
    lock.try_lock().map_err(io::Error::other)?;
    Ok(lock)
}

/// Publish before updating live rules. Listeners may open only after this succeeds.
/// A failed firewall update leaves the stricter snapshot available for retry.
pub(crate) fn publish(
    root: &Path,
    extra: impl IntoIterator<Item = Ipv4Addr>,
    dns: Option<Ipv4Addr>,
) -> io::Result<()> {
    let _lock = lock(root)?;
    let mut addresses = read_optional(root)?;
    addresses.extend(crate::cluster::protected_addresses(root)?);
    addresses.extend(extra);
    if addresses.len() > MAX_ADDRESSES || dns.is_some_and(|dns| addresses.contains(&dns)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many protected destinations or DNS upstream is protected",
        ));
    }
    super::linux::protection::apply_existing(root, &addresses, false)?;
    crate::host::atomic_json(
        &root.join(SNAPSHOT),
        &Snapshot {
            version: versions::STATE,
            addresses: addresses.clone(),
        },
    )?;
    // Re-enumerate after publication. New supervisors read the published snapshot
    // again after installing their node table and before spawning a VMM.
    super::linux::protection::apply_existing(root, &addresses, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn snapshot_retains_old_addresses_and_rejects_dns_conflicts() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let first = Ipv4Addr::new(1, 2, 3, 4);
        let second = Ipv4Addr::new(5, 6, 7, 8);
        publish(root.path(), [first], None)?;
        publish(root.path(), [second], None)?;
        assert_eq!(read(root.path())?, BTreeSet::from([first, second]));
        assert!(publish(root.path(), [], Some(first)).is_err());
        assert_eq!(read(root.path())?, BTreeSet::from([first, second]));
        Ok(())
    }

    #[test]
    fn snapshot_rejects_missing_unsupported_oversized_public_and_symlink_files() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join(SNAPSHOT);
        assert!(read(root.path()).is_err());
        crate::host::atomic_json(
            &path,
            &Snapshot {
                version: versions::STATE + 1,
                addresses: BTreeSet::new(),
            },
        )?;
        assert!(read(root.path()).is_err());
        let addresses = (0..=MAX_ADDRESSES as u32).map(Ipv4Addr::from).collect();
        crate::host::atomic_json(
            &path,
            &Snapshot {
                version: versions::STATE,
                addresses,
            },
        )?;
        assert!(read(root.path()).is_err());
        publish_empty(&path)?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))?;
        assert!(read(root.path()).is_err());
        std::fs::remove_file(&path)?;
        let target = root.path().join("other.json");
        publish_empty(&target)?;
        symlink(target, &path)?;
        assert!(read(root.path()).is_err());
        Ok(())
    }

    fn publish_empty(path: &Path) -> io::Result<()> {
        crate::host::atomic_json(
            path,
            &Snapshot {
                version: versions::STATE,
                addresses: BTreeSet::new(),
            },
        )
    }
}
