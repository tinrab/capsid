use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions, TryLockError},
    net::Ipv4Addr,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use super::{
    NetworkOptions,
    command::{self, Element, Namespace, Ruleset},
    daemons,
    lease::LeaseRecord,
    policy,
    slots::SLOTS,
};
use crate::{
    cluster,
    error::{Error, Result},
    host::{self, IgnoreNotFound, StateLayout},
    supervisor::{ProcessState, Snapshot as Status},
    versions,
};

const MAX_ADDRESSES: usize = 1024;
const MAX_TABLE_ELEMENTS: usize = 4096;
const SNAPSHOT: &str = "network-protected.json";
const LOCK: &str = "network-protected.lock";
const UPDATE_TIMEOUT: Duration = Duration::from_secs(5);
const LEASE_SET: &str = "lease4";
const PROTECTED_SET: &str = "protected4";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u32,
    addresses: BTreeSet<Ipv4Addr>,
}

pub(crate) fn read(root: &Path) -> Result<BTreeSet<Ipv4Addr>> {
    let snapshot: Snapshot = cluster::private_read(&root.join(SNAPSHOT))?;
    if snapshot.version != versions::STATE_RECORD || snapshot.addresses.len() > MAX_ADDRESSES {
        return Err(Error::internal("invalid node protection snapshot"));
    }
    Ok(snapshot.addresses)
}

pub(crate) fn read_optional(root: &Path) -> Result<BTreeSet<Ipv4Addr>> {
    Ok(read(root).ignore_not_found()?.unwrap_or_default())
}

fn lock(root: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(root.join(LOCK))?;
    if !lock.metadata()?.is_file() {
        return Err(Error::internal(
            "node protection lock must be a regular file",
        ));
    }

    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(TryLockError::WouldBlock) => Err(Error::busy("node protection is being updated")),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

fn reject_upstream(addresses: &BTreeSet<Ipv4Addr>, upstream: Ipv4Addr) -> Result<()> {
    if addresses.contains(&upstream) {
        return Err(Error::invalid("network DNS upstream is protected"));
    }
    Ok(())
}

// A standalone network owner publishes its own snapshot, under the same
// contract as Cell's roles; otherwise its upstream must not be protected.
pub(crate) fn check_upstream(root: &Path, options: &NetworkOptions) -> Result<()> {
    match read(root).ignore_not_found()? {
        Some(addresses) => reject_upstream(&addresses, options.dns_upstream),
        None => publish(
            root,
            options.protected_addresses.iter().copied(),
            Some(options.dns_upstream),
        ),
    }
}

pub(crate) fn publish(
    root: &Path,
    extra: impl IntoIterator<Item = Ipv4Addr>,
    dns: Option<Ipv4Addr>,
) -> Result<()> {
    let _lock = lock(root)?;
    let mut addresses = read_optional(root)?;
    addresses.extend(cluster::protected_addresses(root)?);
    addresses.extend(extra);
    if addresses.len() > MAX_ADDRESSES {
        return Err(Error::invalid("too many protected destinations"));
    }

    if let Some(dns) = dns {
        reject_upstream(&addresses, dns)?;
    }

    apply_existing(root, &addresses, Apply::Check)?;
    host::atomic_json(
        &root.join(SNAPSHOT),
        &Snapshot {
            version: versions::STATE_RECORD,
            addresses: addresses.clone(),
        },
    )?;
    // Re-enumerate after publication. New supervisors read the published snapshot
    // again after installing their node table and before spawning a VMM.
    apply_existing(root, &addresses, Apply::Update)
}

// Called by a supervisor after it installs its node table.
pub(crate) fn refresh(root: &Path, lease: &LeaseRecord, node: Namespace<'_>) -> Result<()> {
    if !lease.uplink.exists() {
        return Ok(());
    }

    let _lock = lock(root)?;
    let addresses = read_optional(root)?;
    reject_upstream(&addresses, lease.options.dns_upstream)?;
    if !addresses.is_empty() {
        update(lease, &addresses, node)?;
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Apply {
    Check,
    Update,
}

fn apply_existing(root: &Path, addresses: &BTreeSet<Ipv4Addr>, apply: Apply) -> Result<()> {
    let deadline = Instant::now() + UPDATE_TIMEOUT;
    let Some(entries) = fs::read_dir(root.attempts()).ignore_not_found()? else {
        return Ok(());
    };
    let boot = host::boot_id()?;
    let namespace = daemons::namespace("/proc/thread-self/ns/net")?;
    let mut leases = Vec::new();
    for (count, entry) in entries.enumerate() {
        check_deadline(deadline)?;
        if count >= usize::from(SLOTS) {
            return Err(Error::internal("too many network attempt directories"));
        }

        let Some(attempt) = entry?
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
        else {
            continue;
        };
        let directory = root.attempt(attempt);
        let Some(lease) = LeaseRecord::read(&directory)? else {
            continue;
        };
        if lease.host_boot_id != boot || !lease.uplink.exists() {
            continue;
        }

        if !lease.valid(attempt) || lease.parent_namespace != namespace {
            return Err(Error::conflict("invalid node network lease ownership"));
        }

        leases.push((directory, lease));
    }

    if leases.is_empty() {
        return Ok(());
    }

    let tables = command::nft_list(Namespace::Current, &["tables"])?;
    for (directory, lease) in leases {
        check_deadline(deadline)?;
        if tables.table(&lease.table()).is_none() {
            let status: Status = host::read_json(&directory.status())?;
            if status.attempt != lease.attempt
                || status.host_boot_id != boot
                || status.supervisor != lease.supervisor
                || !matches!(
                    status.runtime,
                    ProcessState::NotStarted | ProcessState::Exited { .. }
                )
            {
                return Err(Error::conflict(
                    "execution may be live without its node protection table",
                ));
            }

            // A preparing supervisor refreshes protection after creating its table.
            continue;
        }

        reject_upstream(addresses, lease.options.dns_upstream)?;
        if apply == Apply::Update {
            update(&lease, addresses, Namespace::Current)?;
        }
    }
    Ok(())
}

fn check_deadline(deadline: Instant) -> Result<()> {
    if Instant::now() >= deadline {
        return Err(Error::timed_out("node protection update timed out"));
    }
    Ok(())
}

// The addresses already in a lease's table plus `addresses`, after checking
// that the table still belongs to the lease.
fn merged_set(
    lease: &LeaseRecord,
    table: &Ruleset,
    addresses: &BTreeSet<Ipv4Addr>,
) -> Result<BTreeSet<Ipv4Addr>> {
    let name = lease.table();
    let owned = table
        .table(&name)
        .is_some_and(|table| table.comment.as_deref() == Some(lease.owner().as_str()));
    if !owned
        || !table
            .set(&name, LEASE_SET)
            .is_some_and(|set| set.holds_only(lease.peer_ip()))
    {
        return Err(Error::conflict(
            "refusing to update foreign network protection",
        ));
    }

    let protected = table
        .set(&name, PROTECTED_SET)
        .ok_or_else(|| Error::conflict("missing node protection set"))?;
    let elements = protected.elements();
    let mut merged = addresses.clone();
    for element in elements {
        let Element::Address(address) = element else {
            return Err(Error::unsupported("unsupported node protection element"));
        };
        merged.insert(*address);
    }

    if elements.len() > MAX_TABLE_ELEMENTS || merged.len() > MAX_TABLE_ELEMENTS {
        return Err(Error::invalid("too many node protection elements"));
    }
    Ok(merged)
}

fn update(
    lease: &LeaseRecord,
    addresses: &BTreeSet<Ipv4Addr>,
    namespace: Namespace<'_>,
) -> Result<()> {
    let name = lease.table();
    let table = command::nft_list(namespace, &["table", command::FAMILY, &name])?;
    let merged = merged_set(lease, &table, addresses)?;
    if merged.is_empty() {
        return Ok(());
    }
    command::nft(namespace, &policy::protection(&name, &merged))
}

#[cfg(test)]
mod tests;
