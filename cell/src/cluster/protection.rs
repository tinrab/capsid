//! Only operator-selected role destinations become guest-denied addresses.

use std::collections::BTreeSet;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;

use super::{Identity, outbound::Connectivity, present, private_read, worker::Membership};

pub(crate) fn protected_addresses(root: &Path) -> io::Result<BTreeSet<Ipv4Addr>> {
    let mut addresses = BTreeSet::new();
    let mut add = |address: IpAddr| {
        if let IpAddr::V4(address) = address.to_canonical() {
            addresses.insert(address);
        }
    };
    for name in ["cluster/identity.json", "cluster/bootstrap.json"] {
        if present(&root.join(name))? {
            let identity: Identity = private_read(&root.join(name))?;
            add(SocketAddr::from(identity.info.endpoint).ip());
        }
    }
    if present(&root.join("membership.json"))? {
        let membership: Membership = private_read(&root.join("membership.json"))?;
        add(SocketAddr::from(membership.cluster.endpoint).ip());
    }
    if present(&root.join("worker-connectivity.json"))? {
        match private_read(&root.join("worker-connectivity.json"))? {
            Connectivity::Direct(endpoint) => add(SocketAddr::from(endpoint).ip()),
            Connectivity::Outbound(relay) => add(SocketAddr::from(relay.endpoint).ip()),
            _ => {}
        }
    }
    if present(&root.join("peer/config.json"))? {
        let config: cell_p2p::Config = private_read(&root.join("peer/config.json"))?;
        config.validate().map_err(io::Error::other)?;
        for address in config.ip_addresses() {
            add(address);
        }
    }
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_configured_peers_and_worker_paths_without_publishing_credentials()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        std::fs::create_dir(root.path().join("peer"))?;
        let remote = cell_p2p::Identity::generate().peer_id();
        let config: cell_p2p::Config = serde_json::from_value(serde_json::json!({
            "network":"test", "listen":["/ip4/1.2.3.4/tcp/1234"],
            "advertise":["/ip6/::ffff:5.6.7.8/tcp/1234"],
            "peers":[{"id":remote,"addresses":[format!("/ip4/9.10.11.12/tcp/1234/p2p/{remote}")],"protocols":[],"gossip":false}],
            "protocols":[],"topics":[],"relays":[],"relay_server":null,"limits":{}
        }))?;
        crate::host::atomic_json(&root.path().join("peer/config.json"), &config)?;
        let connectivity = Connectivity::Outbound(super::super::outbound::RelayTarget {
            node: crate::domain::NodeId::new(),
            endpoint: "192.168.1.1:1234".parse()?,
        });
        crate::host::atomic_json(&root.path().join("worker-connectivity.json"), &connectivity)?;
        assert_eq!(
            protected_addresses(root.path())?,
            BTreeSet::from([
                Ipv4Addr::new(1, 2, 3, 4),
                Ipv4Addr::new(5, 6, 7, 8),
                Ipv4Addr::new(9, 10, 11, 12),
                Ipv4Addr::new(192, 168, 1, 1),
            ])
        );
        crate::host::atomic_json(
            &root.path().join("peer/config.json"),
            &serde_json::json!({"invalid":true}),
        )?;
        assert!(protected_addresses(root.path()).is_err());
        Ok(())
    }
}
