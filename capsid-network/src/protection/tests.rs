use capsid_core::testing::Result;
use capsid_host::ProcessOnBoot;
use capsid_model::AttemptId;

use super::*;
use crate::Uplink;

fn ruleset(value: serde_json::Value) -> Result<Ruleset> {
    Ok(serde_json::from_value(value)?)
}

#[test]
fn test_update_preserves_old_protections_and_requires_table_and_subnet_ownership() -> Result {
    let lease = LeaseRecord {
        schema_version: versions::STATE_RECORD,
        attempt: AttemptId::new(),
        parent_namespace: daemons::namespace(THREAD_NAMESPACE)?,
        supervisor: ProcessOnBoot::current()?,
        slot: Some(1),
        options: NetworkOptions::default(),
        mib_per_second: 8,
        uplink: Uplink::Public { broker: None },
        private_context: None,
        node_addresses: Vec::new(),
        dns: None,
        gateway: None,
        proxy: None,
        uplink_helper: None,
    };
    let table = serde_json::json!({"nftables":[
        {"metainfo":{"version":"1.1.1"}},
        {"table":{"family":"inet","name":lease.table(),"comment":lease.owner()}},
        {"set":{"family":"inet","table":lease.table(),"name":"lease4","elem":[lease.peer_ip()?.to_string()]}},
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
