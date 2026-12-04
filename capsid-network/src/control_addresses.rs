use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
};

use capsid_error::Result;
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{Connectivity, Identity, Membership, private_read};
use capsid_p2p::Config as PeerConfig;

pub(crate) fn control_addresses(root: &Path) -> Result<BTreeSet<Ipv4Addr>> {
    let mut addresses = BTreeSet::new();
    let mut add = |address: IpAddr| {
        if let IpAddr::V4(address) = address.to_canonical() {
            addresses.insert(address);
        }
    };
    for path in [root.cluster_identity(), root.cluster_bootstrap()] {
        if let Some(identity) = private_read::<Identity>(&path).ignore_not_found()? {
            add(SocketAddr::from(identity.endpoint).ip());
        }
    }

    if let Some(membership) = private_read::<Membership>(&root.membership()).ignore_not_found()? {
        for endpoint in membership.cluster.controllers {
            add(SocketAddr::from(endpoint).ip());
        }
    }

    if let Some(Connectivity::Direct(endpoint)) =
        private_read::<Connectivity>(&root.worker_connectivity()).ignore_not_found()?
    {
        add(SocketAddr::from(endpoint).ip());
    }

    if let Some(config) = private_read::<PeerConfig>(&root.peer_config()).ignore_not_found()? {
        config.validate()?;
        for address in config.ip_addresses() {
            add(address);
        }
    }
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_host::atomic_json;
    use serde_json::json;

    use super::*;

    type TestResult<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_derives_configured_peers_and_worker_paths_without_publishing_credentials() -> TestResult
    {
        let root = tempfile::tempdir()?;
        fs::create_dir(root.path().peer())?;
        let remote = capsid_p2p::Identity::generate().peer_id();
        let config: PeerConfig = serde_json::from_value(json!({
            "network":"test", "listen":["/ip4/1.2.3.4/tcp/1234"],
            "advertise":["/ip6/::ffff:5.6.7.8/tcp/1234"],
            "peers":[{"id":remote,"addresses":[format!("/ip4/9.10.11.12/tcp/1234/p2p/{remote}")],"protocols":[],"gossip":false}],
            "protocols":[],"topics":[],"relays":[],"relay_server":null,"limits":{}
        }))?;
        atomic_json(&root.path().peer_config(), &config)?;
        let connectivity = Connectivity::Direct("192.168.1.1:1234".parse()?);
        atomic_json(&root.path().worker_connectivity(), &connectivity)?;
        assert_eq!(
            control_addresses(root.path())?,
            BTreeSet::from([
                Ipv4Addr::new(1, 2, 3, 4),
                Ipv4Addr::new(5, 6, 7, 8),
                Ipv4Addr::new(9, 10, 11, 12),
                Ipv4Addr::new(192, 168, 1, 1),
            ])
        );
        atomic_json(&root.path().peer_config(), &json!({"invalid":true}))?;
        assert!(control_addresses(root.path()).is_err());
        Ok(())
    }
}
