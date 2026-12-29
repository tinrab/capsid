use std::{collections::BTreeSet, fs::File, net::Ipv4Addr};

use capsid_error::{Error, Result};
use capsid_host::AttemptDir;

use crate::{
    FaultPoint,
    command::{self, Interface, Namespace, Route},
    lease::LeaseRecord,
    policy,
    slots::SUBNET_PREFIX,
};

const MAX_PROTECTED: usize = 1024;

const MAX_INTERFACE_NAME: usize = 15;

pub(crate) const UPLINK_LINK: &str = "uplink0";

// Connects the new namespace to the node through a veth pair and installs the
// node-side table for it. Returns the node addresses the instance must not reach.
pub(crate) fn attach(
    record: &mut LeaseRecord,
    directory: &AttemptDir,
    parent: &File,
    fault_point: FaultPoint<'_>,
) -> Result<BTreeSet<Ipv4Addr>> {
    let interface = record.interface();
    let owner = record.owner();
    let current = Namespace::Current;
    let node = Namespace::Node(parent);
    // Linux ignores IFLA_IFALIAS on initial creation. Keep both ends private
    // until the node end is tagged, so every interruption is collectible.
    command::ip(
        current,
        &[
            "link",
            "add",
            UPLINK_LINK,
            "type",
            "veth",
            "peer",
            "name",
            &interface,
        ],
    )?;
    fault_point.reach("network_link_private")?;
    command::ip(current, &["link", "set", &interface, "alias", &owner])?;
    fault_point.reach("network_link_tagged")?;
    command::ip(
        current,
        &[
            "link",
            "set",
            &interface,
            "netns",
            &command::descriptor_path(parent),
        ],
    )?;
    fault_point.reach("network_link_created")?;
    let node_address = format!("{}/{SUBNET_PREFIX}", record.node_ip()?);
    command::ip(node, &["addr", "add", &node_address, "dev", &interface])?;
    let uplink = route_device(node, record.options.dns_upstream)?;
    let protected = protected_addresses(node, &record.options.protected_addresses)?;
    record.node_addresses = protected.iter().copied().collect();
    record.write(directory)?;
    let table = record.table();
    let rules = policy::Node {
        table: &table,
        owner: &owner,
        interface: &interface,
        uplink: &uplink,
        peer: record.peer_ip()?,
        protected: &protected,
    }
    .render();
    command::nft(node, &rules)?;
    fault_point.reach("network_node_policy")?;
    command::ip(node, &["link", "set", &interface, "up"])?;
    let peer_address = format!("{}/{SUBNET_PREFIX}", record.peer_ip()?);
    command::ip(current, &["addr", "add", &peer_address, "dev", UPLINK_LINK])?;
    command::ip(current, &["link", "set", UPLINK_LINK, "up"])?;
    command::ip(
        current,
        &[
            "route",
            "add",
            "default",
            "via",
            &record.node_ip()?.to_string(),
        ],
    )?;
    Ok(protected)
}

// Cuts the namespace off from the node, and with it from everything but the
// private network, whose gateway has its own socket.
pub(crate) fn detach() -> Result<()> {
    command::ip(Namespace::Current, &["link", "set", UPLINK_LINK, "down"])
}

fn route_device(node: Namespace<'_>, destination: Ipv4Addr) -> Result<String> {
    let routes: Vec<Route> = command::ip_json(node, &["route", "get", &destination.to_string()])?;
    let device = routes
        .into_iter()
        .next()
        .and_then(|route| route.dev)
        .ok_or_else(|| Error::unsupported("no node route to the public DNS upstream"))?;
    let valid = !device.is_empty()
        && device.len() <= MAX_INTERFACE_NAME
        && device
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte));
    if !valid {
        return Err(Error::unsupported("unsupported node uplink name"));
    }
    Ok(device)
}

pub(crate) fn protected_addresses(
    node: Namespace<'_>,
    configured: &[Ipv4Addr],
) -> Result<BTreeSet<Ipv4Addr>> {
    let interfaces: Vec<Interface> = command::ip_json(node, &["-4", "addr", "show"])?;
    let protected: BTreeSet<Ipv4Addr> = configured
        .iter()
        .copied()
        .chain(
            interfaces
                .iter()
                .flat_map(|interface| &interface.addr_info)
                .filter_map(|address| address.local),
        )
        .collect();
    if protected.len() > MAX_PROTECTED {
        return Err(Error::invalid("too many protected node addresses"));
    }
    Ok(protected)
}
