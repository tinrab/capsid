use std::{
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::AttemptId;

use super::*;
use crate::Uplink;

#[test]
fn test_snapshot_retains_old_addresses_and_rejects_dns_conflicts() -> Result {
    let root = tempfile::tempdir()?;
    let first = Ipv4Addr::new(1, 2, 3, 4);
    let second = Ipv4Addr::new(5, 6, 7, 8);
    publish(&StateRoot::new(root.path()), [first], None)?;
    publish(&StateRoot::new(root.path()), [second], None)?;
    assert_eq!(
        read(&StateRoot::new(root.path()))?,
        BTreeSet::from([first, second])
    );
    assert!(publish(&StateRoot::new(root.path()), [], Some(first)).is_err());
    assert_eq!(
        read(&StateRoot::new(root.path()))?,
        BTreeSet::from([first, second])
    );
    Ok(())
}

#[test]
fn test_snapshot_rejects_missing_unsupported_oversized_public_and_symlink_files() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).network_protection();
    assert!(read(&StateRoot::new(root.path())).is_err());
    write(&path, versions::STATE_RECORD + 1, BTreeSet::new())?;
    assert!(read(&StateRoot::new(root.path())).is_err());
    let addresses = (0..=MAX_ADDRESSES as u32).map(Ipv4Addr::from).collect();
    write(&path, versions::STATE_RECORD, addresses)?;
    assert!(read(&StateRoot::new(root.path())).is_err());
    write(&path, versions::STATE_RECORD, BTreeSet::new())?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
    assert!(read(&StateRoot::new(root.path())).is_err());
    fs::remove_file(&path)?;
    let target = root.path().join("other.json");
    write(&target, versions::STATE_RECORD, BTreeSet::new())?;
    symlink(target, &path)?;
    assert!(read(&StateRoot::new(root.path())).is_err());
    Ok(())
}

fn write(path: &Path, schema_version: u32, addresses: BTreeSet<Ipv4Addr>) -> Result<()> {
    Ok(capsid_host::atomic_json(
        path,
        &Snapshot {
            schema_version,
            addresses,
        },
    )?)
}

fn ruleset(value: serde_json::Value) -> Result<Ruleset> {
    Ok(serde_json::from_value(value)?)
}

#[test]
fn test_update_preserves_old_protections_and_requires_table_and_subnet_ownership() -> Result {
    let lease = LeaseRecord {
        schema_version: versions::STATE_RECORD,
        attempt: AttemptId::new(),
        host_boot_id: capsid_host::boot_id()?,
        parent_namespace: daemons::namespace(THREAD_NAMESPACE)?,
        supervisor: capsid_host::process_identity(std::process::id())?,
        slot: 1,
        options: NetworkOptions::default(),
        uplink: Uplink::Public { broker: None },
        private_context: None,
        node_addresses: Vec::new(),
        dns: None,
        gateway: None,
        proxy: None,
    };
    let table = serde_json::json!({"nftables":[
        {"metainfo":{"version":"1.1.1"}},
        {"table":{"family":"inet","name":lease.table(),"comment":lease.owner()}},
        {"set":{"family":"inet","table":lease.table(),"name":"lease4","elem":[lease.peer_ip().to_string()]}},
        {"set":{"family":"inet","table":lease.table(),"name":"protected4","elem":["1.2.3.4"]}}
    ]});
    let addresses = BTreeSet::from([Ipv4Addr::new(5, 6, 7, 8)]);
    assert_eq!(
        merged_set(&lease, &ruleset(table.clone())?, &addresses)?,
        BTreeSet::from([Ipv4Addr::new(1, 2, 3, 4), Ipv4Addr::new(5, 6, 7, 8)])
    );
    let mut foreign = table.clone();
    foreign["nftables"][1]["table"]["comment"] = serde_json::json!("foreign");
    assert!(merged_set(&lease, &ruleset(foreign)?, &addresses).is_err());
    let mut wrong_subnet = table.clone();
    wrong_subnet["nftables"][2]["set"]["elem"] = serde_json::json!(["100.127.0.2"]);
    assert!(merged_set(&lease, &ruleset(wrong_subnet)?, &addresses).is_err());
    let mut unsupported = table;
    unsupported["nftables"][3]["set"]["elem"] =
        serde_json::json!([{"prefix":{"addr":"1.2.3.0","len":24}}]);
    assert!(merged_set(&lease, &ruleset(unsupported)?, &addresses).is_err());
    Ok(())
}
