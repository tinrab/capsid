//! Update only tables whose boot, attempt, and subnet ownership match the journal.

use super::{Lease, NetworkLease, SLOTS, command};
use crate::{
    cluster, host,
    supervisor::{ProcessState, Snapshot},
    versions,
};
use rustix::fs::MetadataExt;
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    net::Ipv4Addr,
    path::Path,
    time::{Duration, Instant},
};

pub(in crate::egress) fn apply_existing(
    root: &Path,
    addresses: &BTreeSet<Ipv4Addr>,
    apply: bool,
) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let entries = match fs::read_dir(root.join("attempts")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let boot = host::boot_id()?;
    let namespace = File::open("/proc/thread-self/ns/net")?.metadata()?.ino();
    let mut leases = Vec::new();
    for (count, entry) in entries.enumerate() {
        check_deadline(deadline)?;
        if count >= usize::from(SLOTS) {
            return Err(io::Error::other("too many network attempt directories"));
        }
        let directory = entry?.path();
        let lease: Lease = match cluster::private_read(&directory.join("network.json")) {
            Ok(lease) => lease,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if lease.host_boot_id != boot || !lease.public_egress && lease.restricted.is_none() {
            continue;
        }
        if directory.file_name().and_then(|name| name.to_str()) != Some(&lease.attempt.to_string())
            || lease.schema_version != versions::STATE
            || lease.slot >= SLOTS
            || lease.parent_namespace != namespace
        {
            return Err(io::Error::other("invalid node network lease ownership"));
        }
        leases.push((directory, lease));
    }
    if leases.is_empty() {
        return Ok(());
    }
    let tables: serde_json::Value =
        serde_json::from_slice(&command(&[], &["nft", "-json", "list", "tables"], None)?)?;
    for (directory, lease) in leases {
        check_deadline(deadline)?;
        let present = tables
            .get("nftables")
            .and_then(|rows| rows.as_array())
            .into_iter()
            .flatten()
            .filter_map(|row| row.get("table"))
            .any(|table| {
                table.get("family").and_then(|v| v.as_str()) == Some("inet")
                    && table.get("name").and_then(|v| v.as_str()) == Some(&lease.table())
            });
        if !present {
            let snapshot: Snapshot = host::read_json(&directory.join("status.json"))?;
            if snapshot.attempt != lease.attempt
                || snapshot.host_boot_id != boot
                || snapshot.supervisor != lease.supervisor
                || !matches!(
                    snapshot.runtime,
                    ProcessState::NotStarted | ProcessState::Exited { .. }
                )
            {
                return Err(io::Error::other(
                    "execution may be live without its node protection table",
                ));
            }
            // A preparing supervisor refreshes protection after creating its table.
            continue;
        }
        if addresses.contains(&lease.options.dns_upstream) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "live network DNS upstream is protected",
            ));
        }
        if apply {
            update(&lease, addresses, &[])?;
        }
    }
    Ok(())
}

fn check_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "node protection update timed out",
        ));
    }
    Ok(())
}

fn merged_set(
    lease: &Lease,
    table: &serde_json::Value,
    addresses: &BTreeSet<Ipv4Addr>,
) -> io::Result<BTreeSet<Ipv4Addr>> {
    let rows = table
        .get("nftables")
        .and_then(|rows| rows.as_array())
        .ok_or_else(|| io::Error::other("invalid node protection table"))?;
    let owned = rows.iter().filter_map(|row| row.get("table")).any(|table| {
        table.get("family").and_then(|v| v.as_str()) == Some("inet")
            && table.get("name").and_then(|v| v.as_str()) == Some(&lease.table())
            && table.get("comment").and_then(|v| v.as_str()) == Some(&lease.owner())
    });
    let set = |name| {
        rows.iter().filter_map(|row| row.get("set")).find(|set| {
            set.get("name").and_then(|v| v.as_str()) == Some(name)
                && set.get("table").and_then(|v| v.as_str()) == Some(&lease.table())
                && set.get("family").and_then(|v| v.as_str()) == Some("inet")
        })
    };
    if !owned
        || set("lease4").and_then(|set| set.get("elem"))
            != Some(&serde_json::json!([lease.peer_ip().to_string()]))
    {
        return Err(io::Error::other(
            "refusing to update foreign network protection",
        ));
    }
    let protected =
        set("protected4").ok_or_else(|| io::Error::other("missing node protection set"))?;
    let mut merged = addresses.clone();
    if let Some(elements) = protected.get("elem") {
        let elements = elements
            .as_array()
            .ok_or_else(|| io::Error::other("invalid node protection elements"))?;
        if elements.len() > 4096 {
            return Err(io::Error::other("too many node protection elements"));
        }
        for element in elements {
            let address = element
                .as_str()
                .ok_or_else(|| io::Error::other("unsupported node protection element"))?;
            merged.insert(address.parse().map_err(io::Error::other)?);
        }
    }
    if merged.len() > 4096 {
        return Err(io::Error::other("too many node protection elements"));
    }
    Ok(merged)
}

fn update(lease: &Lease, addresses: &BTreeSet<Ipv4Addr>, prefix: &[String]) -> io::Result<()> {
    let table: serde_json::Value = serde_json::from_slice(&command(
        prefix,
        &["nft", "-json", "list", "table", "inet", &lease.table()],
        None,
    )?)?;
    let merged = merged_set(lease, &table, addresses)?;
    let elements = merged
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let mut policy = format!("flush set inet {} protected4\n", lease.table());
    if !merged.is_empty() {
        policy.push_str(&format!(
            "add element inet {} protected4 {{ {elements} }}\n",
            lease.table()
        ));
    }
    command(prefix, &["nft", "-f", "-"], Some(&policy))?;
    Ok(())
}

pub(super) fn refresh(network: &NetworkLease) -> io::Result<()> {
    if !network.lease.public_egress && network.lease.restricted.is_none() {
        return Ok(());
    }
    let root = network
        .directory
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| io::Error::other("invalid network attempt directory"))?;
    let _lock = super::super::protection::lock(root)?;
    let addresses = super::super::protection::read_optional(root)?;
    if addresses.contains(&network.lease.options.dns_upstream) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "network DNS upstream is protected",
        ));
    }
    if !addresses.is_empty() {
        update(&network.lease, &addresses, &network.node_prefix())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress::NetworkOptions;
    use crate::egress::linux::AttemptId;

    #[test]
    fn update_preserves_old_protections_and_requires_table_and_subnet_ownership() -> io::Result<()>
    {
        let lease = Lease {
            schema_version: versions::STATE,
            restricted: None,
            proxy_socket: None,
            node_addresses: Vec::new(),
            proxy: None,
            private_context: None,
            public_egress: true,
            gateway: None,
            attempt: AttemptId::new(),
            host_boot_id: host::boot_id()?,
            parent_namespace: File::open("/proc/thread-self/ns/net")?.metadata()?.ino(),
            supervisor: host::process_identity(std::process::id())?,
            slot: 1,
            dns: None,
            options: NetworkOptions::default(),
        };
        let table = serde_json::json!({"nftables":[
            {"table":{"family":"inet","name":lease.table(),"comment":lease.owner()}},
            {"set":{"family":"inet","table":lease.table(),"name":"lease4","elem":[lease.peer_ip().to_string()]}},
            {"set":{"family":"inet","table":lease.table(),"name":"protected4","elem":["1.2.3.4"]}}
        ]});
        let addresses = BTreeSet::from([Ipv4Addr::new(5, 6, 7, 8)]);
        assert_eq!(
            merged_set(&lease, &table, &addresses)?,
            BTreeSet::from([Ipv4Addr::new(1, 2, 3, 4), Ipv4Addr::new(5, 6, 7, 8)])
        );
        let mut foreign = table.clone();
        foreign["nftables"][0]["table"]["comment"] = serde_json::json!("foreign");
        assert!(merged_set(&lease, &foreign, &addresses).is_err());
        let mut wrong_subnet = table.clone();
        wrong_subnet["nftables"][1]["set"]["elem"] = serde_json::json!(["100.127.0.2"]);
        assert!(merged_set(&lease, &wrong_subnet, &addresses).is_err());
        let mut unsupported = table;
        unsupported["nftables"][2]["set"]["elem"] =
            serde_json::json!([{"prefix":{"addr":"1.2.3.0","len":24}}]);
        assert!(merged_set(&lease, &unsupported, &addresses).is_err());
        Ok(())
    }
}
