use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::{IpAddr, UdpSocket},
    path::{Path, PathBuf},
};

use capsid_core::IgnoreNotFound as _;
use capsid_error::Result;
use capsid_network::command::{self, Namespace};
use ipnet::IpNet;
use serde::{Deserialize, Serialize};

const LOOPBACK: &str = "lo";

// Discards what it gets, if anything listens there at all.
const DISCARD_PORT: u16 = 9;

// Answers for an interface's own addresses alone.
const ARP_IGNORE: u8 = 1;

// Asks under an address of the interface itself.
const ARP_ANNOUNCE: u8 = 2;

const RP_FILTER_STRICT: u8 = 1;

const RP_FILTER_LOOSE: u8 = 2;

// How long a floating address stays on the host after its helper is gone.
const LIFETIME_SECONDS: &str = "10";

// More than a host has, but for one with a network for each container.
const MAX_LINKS: usize = 32;

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Debug, Deserialize)]
struct Interface {
    // `ip` prints an empty object for each interface that is down.
    #[serde(default)]
    ifname: String,

    #[serde(default)]
    addr_info: Vec<Assigned>,
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Debug, Deserialize)]
struct Assigned {
    #[serde(default)]
    local: Option<IpAddr>,

    prefixlen: u8,

    scope: String,
}

impl Assigned {
    fn network(&self) -> Option<IpNet> {
        IpNet::new(self.local?, self.prefixlen).ok()
    }
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Debug, Deserialize)]
struct Neighbor {
    dst: IpAddr,

    dev: String,

    #[serde(default)]
    lladdr: Option<String>,
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Debug, Deserialize)]
struct Route {
    #[serde(default)]
    gateway: Option<IpAddr>,

    #[serde(default)]
    dev: Option<String>,

    #[serde(default)]
    prefsrc: Option<IpAddr>,
}

// `address` as part of a name in the files of BIRD and nftables.
pub(crate) fn name_part(address: IpAddr) -> String {
    address.to_string().replace(['.', ':'], "_")
}

// The way to another host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Way {
    pub device: String,

    pub local: IpAddr,

    pub direct: bool,
}

// What the host's network is like now.
#[derive(Debug)]
pub(crate) struct Network {
    interfaces: Vec<Interface>,

    neighbors: Vec<Neighbor>,
}

impl Network {
    pub(crate) fn read() -> Result<Self> {
        Ok(Self {
            interfaces: command::ip_json(Namespace::Current, &["address", "show", "up"])?,
            neighbors: command::ip_json(Namespace::Current, &["neighbor", "show"])?,
        })
    }

    fn assigned(&self) -> impl Iterator<Item = (&str, IpNet)> {
        self.interfaces.iter().flat_map(|interface| {
            interface
                .addr_info
                .iter()
                .filter(|assigned| assigned.scope == "global")
                .filter_map(|assigned| Some((interface.ifname.as_str(), assigned.network()?)))
        })
    }

    fn on_loopback(&self, address: IpAddr) -> bool {
        self.assigned()
            .any(|(interface, network)| interface == LOOPBACK && network.addr() == address)
    }

    // The interface that has `address`, other than the loopback interface.
    pub(crate) fn holder(&self, address: IpAddr) -> Option<&str> {
        self.assigned()
            .find(|(interface, network)| *interface != LOOPBACK && network.addr() == address)
            .map(|(interface, _)| interface)
    }

    // The interface whose network contains `address`.
    pub(crate) fn neighborhood(&self, address: IpAddr) -> Option<&str> {
        self.assigned()
            .filter(|(interface, network)| *interface != LOOPBACK && network.addr() != address)
            .find(|(_, network)| network.contains(&address))
            .map(|(interface, _)| interface)
    }

    // The addresses that others on a link reach this host at, of the family of
    // `address`, without those in `shared`.
    pub(crate) fn links(&self, address: IpAddr, shared: &BTreeSet<IpAddr>) -> BTreeSet<IpNet> {
        self.assigned()
            .filter(|(interface, network)| {
                *interface != LOOPBACK
                    && network.addr().is_ipv4() == address.is_ipv4()
                    && network.prefix_len() < network.max_prefix_len()
                    && !shared.contains(&network.addr())
            })
            .map(|(_, network)| network)
            .take(MAX_LINKS)
            .collect()
    }

    // The link-layer address of a host that `way` leads to. The kernel looks
    // for one it doesn't know, so the answer is there the next time.
    pub(crate) fn link_address(&self, host: IpAddr, way: &Way) -> Option<String> {
        let known = self
            .neighbors
            .iter()
            .find(|neighbor| neighbor.dst == host && neighbor.dev == way.device)
            .and_then(|neighbor| neighbor.lladdr.clone());
        if known.is_none() {
            // Whether the datagram arrives doesn't matter.
            let _ = UdpSocket::bind((way.local, 0))
                .and_then(|socket| socket.send_to(&[], (host, DISCARD_PORT)));
        }
        known
    }
}

// `None` without a route to `host`.
pub(crate) fn way_to(host: IpAddr) -> Option<Way> {
    let routes: Vec<Route> =
        command::ip_json(Namespace::Current, &["route", "get", &host.to_string()]).ok()?;
    let route = routes.into_iter().next()?;
    Some(Way {
        device: route.dev?,
        local: route.prefsrc?,
        direct: route.gateway.is_none(),
    })
}

pub(crate) fn default_gateway() -> Result<Option<IpAddr>> {
    let routes: Vec<Route> =
        command::ip_json(Namespace::Current, &["-4", "route", "show", "default"])?;
    Ok(routes.into_iter().find_map(|route| route.gateway))
}

// What the helper changed on the host, kept in a file before each change, so
// that the next one can undo it.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Changes {
    // On the loopback interface.
    addresses: BTreeSet<IpAddr>,

    // That keepalived may have added, with their interfaces.
    floating: BTreeMap<IpAddr, String>,

    // The earlier value of each setting below `/proc/sys`.
    settings: BTreeMap<PathBuf, String>,
}

pub(crate) struct Applied {
    file: PathBuf,

    changes: Changes,
}

impl Applied {
    // Undoes what an earlier helper left.
    pub(crate) fn recover(file: PathBuf) -> Result<Self> {
        let changes = capsid_host::read_json(&file)
            .ignore_not_found()?
            .unwrap_or_default();
        let mut applied = Self { file, changes };
        applied.undo()?;
        Ok(applied)
    }

    fn save(&self) -> Result<()> {
        Ok(capsid_host::atomic_json(&self.file, &self.changes)?)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.changes == Changes::default()
    }

    // Whether the helper put `address` on an interface through keepalived.
    pub(crate) fn floats(&self, address: IpAddr) -> bool {
        self.changes.floating.contains_key(&address)
    }

    pub(crate) fn may_float(&mut self, address: IpAddr, interface: &str) -> Result<()> {
        let held = self.changes.floating.get(&address);
        if held.is_some_and(|held| held == interface) {
            return Ok(());
        }

        self.changes.floating.insert(address, interface.to_owned());
        self.save()
    }

    // Puts `address` on the loopback interface, unless the operator did.
    pub(crate) fn assign(&mut self, network: &Network, address: IpAddr) -> Result<()> {
        if network.on_loopback(address) {
            return Ok(());
        }

        self.changes.addresses.insert(address);
        self.save()?;
        command::ip(
            Namespace::Current,
            &[
                "address",
                "replace",
                &IpNet::from(address).to_string(),
                "dev",
                LOOPBACK,
            ],
        )
    }

    // Keeps the addresses on the loopback interface out of ARP.
    pub(crate) fn keep_quiet(&mut self, interface: &str) -> Result<()> {
        self.set(&setting(interface, "arp_ignore"), ARP_IGNORE)?;
        self.set(&setting(interface, "arp_announce"), ARP_ANNOUNCE)
    }

    // Packets that another edge passes on come from clients that the host
    // reaches by another interface.
    pub(crate) fn accept_detours(&mut self, interface: &str) -> Result<()> {
        let strict = RP_FILTER_STRICT.to_string();
        let everywhere = read_setting(&setting("all", "rp_filter"))?;
        let own = setting(interface, "rp_filter");
        // The higher of the two holds.
        if everywhere.as_deref() == Some(&strict) || read_setting(&own)?.as_deref() == Some(&strict)
        {
            self.set(&own, RP_FILTER_LOOSE)?;
        }
        Ok(())
    }

    fn set(&mut self, setting: &Path, value: u8) -> Result<()> {
        let value = value.to_string();
        let Some(earlier) = read_setting(setting)? else {
            return Ok(());
        };
        if earlier == value {
            return Ok(());
        }

        self.changes
            .settings
            .entry(setting.to_owned())
            .or_insert(earlier);
        self.save()?;
        Ok(fs::write(setting, value)?)
    }

    // Takes back every address that isn't in `kept`.
    pub(crate) fn release(&mut self, kept: &BTreeSet<IpAddr>) -> Result<()> {
        let network = Network::read()?;
        let gone: Vec<IpAddr> = self
            .changes
            .addresses
            .iter()
            .chain(self.changes.floating.keys())
            .filter(|address| !kept.contains(address))
            .copied()
            .collect();
        for address in gone {
            self.drop_floating(&network, address)?;
            if self.changes.addresses.contains(&address) && network.on_loopback(address) {
                delete(address, LOOPBACK)?;
            }

            self.changes.addresses.remove(&address);
            self.changes.floating.remove(&address);
            self.save()?;
        }
        Ok(())
    }

    // Removes a floating address that a killed keepalived left.
    pub(crate) fn drop_floating(&self, network: &Network, address: IpAddr) -> Result<()> {
        if let Some(interface) = network
            .holder(address)
            .filter(|_| self.changes.floating.contains_key(&address))
        {
            delete(address, interface)?;
        }
        Ok(())
    }

    pub(crate) fn undo(&mut self) -> Result<()> {
        self.release(&BTreeSet::new())?;
        for (setting, earlier) in &self.changes.settings {
            // The interface may be gone.
            fs::write(setting, earlier).ignore_not_found()?;
        }

        self.changes.settings.clear();
        fs::remove_file(&self.file).ignore_not_found()?;
        Ok(())
    }
}

fn setting(interface: &str, name: &str) -> PathBuf {
    Path::new("/proc/sys/net/ipv4/conf")
        .join(interface)
        .join(name)
}

fn read_setting(setting: &Path) -> Result<Option<String>> {
    Ok(fs::read_to_string(setting)
        .ignore_not_found()?
        .map(|value| value.trim().to_owned()))
}

fn delete(address: IpAddr, interface: &str) -> Result<()> {
    let network = IpNet::from(address).to_string();
    let deleted = command::ip(
        Namespace::Current,
        &["address", "delete", &network, "dev", interface],
    );
    // keepalived may have been faster.
    if deleted.is_err()
        && !Network::read()?
            .assigned()
            .any(|(other, network)| other == interface && network.addr() == address)
    {
        return Ok(());
    }
    deleted
}

// Keeps a floating address on its interface for another while. The kernel
// removes it if the helper and keepalived are both gone. If it isn't there any
// more, this adds it again, so only a holder may call it.
pub(crate) fn renew(address: IpAddr, interface: &str) -> Result<()> {
    let network = IpNet::from(address).to_string();
    command::ip(
        Namespace::Current,
        &[
            "address",
            "change",
            &network,
            "dev",
            interface,
            "valid_lft",
            LIFETIME_SECONDS,
            "preferred_lft",
            LIFETIME_SECONDS,
        ],
    )
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_an_interface_that_is_down_hides_no_other() -> Result {
        let network = Network {
            interfaces: serde_json::from_str(
                r#"[{}, {"ifname": "lan", "addr_info": [
                    {"local": "10.9.0.1", "prefixlen": 24, "scope": "global"},
                    {"local": "10.9.0.100", "prefixlen": 32, "scope": "global"}
                ]}]"#,
            )?,
            neighbors: Vec::new(),
        };
        let shared = "10.9.0.100".parse()?;
        assert_eq!(network.holder(shared), Some("lan"));
        assert_eq!(network.neighborhood(shared), Some("lan"));
        assert_eq!(
            network.links(shared, &[shared].into()),
            ["10.9.0.1/24".parse()?].into()
        );
        Ok(())
    }
}
