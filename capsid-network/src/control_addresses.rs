use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
};

use capsid_error::Result;
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{Connectivity, Identity, Membership, private_read};

pub(crate) fn protected_addresses(root: &Path) -> Result<BTreeSet<Ipv4Addr>> {
    let mut addresses = BTreeSet::new();
    let mut add = |address: IpAddr| {
        if let IpAddr::V4(address) = address.to_canonical() {
            addresses.insert(address);
        }
    };
    for name in ["cluster/identity.json", "cluster/bootstrap.json"] {
        if present(&root.join(name))? {
            let identity: Identity = private_read(&root.join(name))?;
            add(SocketAddr::from(identity.endpoint).ip());
        }
    }

    if present(&root.membership())? {
        let membership: Membership = private_read(&root.membership())?;
        for endpoint in membership.cluster.controllers {
            add(SocketAddr::from(endpoint).ip());
        }
    }

    if present(&root.worker_connectivity())?
        && let Connectivity::Direct(endpoint) = private_read(&root.worker_connectivity())?
    {
        add(SocketAddr::from(endpoint).ip());
    }

    if present(&root.peer_config())? {
        let config: capsid_p2p::Config = private_read(&root.peer_config())?;
        config.validate()?;
        for address in config.ip_addresses() {
            add(address);
        }
    }
    Ok(addresses)
}

fn present(path: &Path) -> Result<bool> {
    Ok(std::fs::symlink_metadata(path)
        .ignore_not_found()?
        .is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_derives_configured_peers_and_worker_paths_without_publishing_credentials() -> TestResult
    {
        let root = tempfile::tempdir()?;
        std::fs::create_dir(root.path().peer_directory())?;
        let remote = capsid_p2p::Identity::generate().peer_id();
        let config: capsid_p2p::Config = serde_json::from_value(serde_json::json!({
            "network":"test", "listen":["/ip4/1.2.3.4/tcp/1234"],
            "advertise":["/ip6/::ffff:5.6.7.8/tcp/1234"],
            "peers":[{"id":remote,"addresses":[format!("/ip4/9.10.11.12/tcp/1234/p2p/{remote}")],"protocols":[],"gossip":false}],
            "protocols":[],"topics":[],"relays":[],"relay_server":null,"limits":{}
        }))?;
        capsid_host::atomic_json(&root.path().peer_config(), &config)?;
        let connectivity = Connectivity::Direct("192.168.1.1:1234".parse()?);
        capsid_host::atomic_json(&root.path().worker_connectivity(), &connectivity)?;
        assert_eq!(
            protected_addresses(root.path())?,
            BTreeSet::from([
                Ipv4Addr::new(1, 2, 3, 4),
                Ipv4Addr::new(5, 6, 7, 8),
                Ipv4Addr::new(9, 10, 11, 12),
                Ipv4Addr::new(192, 168, 1, 1),
            ])
        );
        capsid_host::atomic_json(
            &root.path().peer_config(),
            &serde_json::json!({"invalid":true}),
        )?;
        assert!(protected_addresses(root.path()).is_err());
        Ok(())
    }
}
