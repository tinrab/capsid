use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
};

use capsid_core::IgnoreNotFound;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_identity::{Connectivity, Identity, Membership, private_read};
use capsid_p2p::Config as PeerConfig;

pub(crate) fn control_addresses(root: &StateRoot) -> Result<BTreeSet<Ipv4Addr>> {
    let mut addresses = BTreeSet::new();
    let mut add = |address: IpAddr| {
        if let IpAddr::V4(address) = address.to_canonical() {
            addresses.insert(address);
        }
    };
    if let Some(endpoint) = private_read::<Identity>(&root.cluster().identity())
        .ignore_not_found()?
        .and_then(|identity| identity.endpoint)
    {
        add(SocketAddr::from(endpoint).ip());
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

    if let Some(config) = private_read::<PeerConfig>(&root.peer().config()).ignore_not_found()? {
        config.validate()?;
        for address in config.ip_addresses() {
            add(address);
        }
    }
    Ok(addresses)
}
