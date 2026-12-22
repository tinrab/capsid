use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::IpAddr,
};

use capsid_error::Result;
use capsid_network::command::{self, Namespace};

use crate::host::name_part;

const TABLE: &str = "capsid_edge_address";

const FAMILIES: [&str; 2] = ["ip", "ip6"];

// What nftables does with packets to the shared addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rules {
    port: u16,

    addresses: BTreeMap<IpAddr, Passing>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Passing {
    // The other edges, which send here what they don't know themselves.
    pub neighbors: BTreeSet<String>,

    pub target: Option<Target>,
}

// An edge on a common link, which gets the packets of connections that this
// one doesn't know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub address: IpAddr,

    pub device: String,
}

impl Rules {
    pub(crate) fn new(port: u16) -> Self {
        Self {
            port,
            addresses: BTreeMap::new(),
        }
    }

    pub(crate) fn add(&mut self, address: IpAddr, passing: Passing) {
        self.addresses.insert(address, passing);
    }

    // Replaces the tables. `passed` are the packets counted so far, which the
    // new counters go on from.
    pub(crate) fn apply(&self, passed: &BTreeMap<IpAddr, u64>) -> Result<()> {
        let script = Script {
            rules: self,
            passed,
        };
        command::nft(Namespace::Current, &script.to_string())
    }
}

struct Script<'a> {
    rules: &'a Rules,

    passed: &'a BTreeMap<IpAddr, u64>,
}

impl fmt::Display for Script<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for family in FAMILIES {
            // nftables has no command that removes a table only if there is
            // one.
            writeln!(formatter, "table {family} {TABLE} {{}}")?;
            writeln!(formatter, "delete table {family} {TABLE}")?;
            let addresses: Vec<_> = self
                .rules
                .addresses
                .iter()
                .filter(|(address, _)| family_of(address) == family)
                .collect();
            if !addresses.is_empty() {
                self.table(formatter, family, &addresses)?;
            }
        }
        Ok(())
    }
}

impl Script<'_> {
    fn table(
        &self,
        formatter: &mut fmt::Formatter<'_>,
        family: &str,
        addresses: &[(&IpAddr, &Passing)],
    ) -> fmt::Result {
        let port = self.rules.port;
        writeln!(formatter, "table {family} {TABLE} {{")?;
        for (address, _) in addresses {
            let packets = self.passed.get(address).copied().unwrap_or_default();
            writeln!(formatter, "  counter {} {{", counter(**address))?;
            writeln!(formatter, "    packets {packets} bytes 0")?;
            writeln!(formatter, "  }}")?;
        }

        writeln!(formatter, "  chain pass {{")?;
        writeln!(
            formatter,
            "    type filter hook prerouting priority mangle; policy accept;"
        )?;
        for (address, passing) in addresses {
            let Some(target) = &passing.target else {
                continue;
            };
            let to = format!("{family} daddr {address} tcp dport {port}");
            let Target {
                address: next,
                device,
            } = target;
            writeln!(formatter, "    {to} tcp flags & (syn | ack) == syn accept")?;
            writeln!(formatter, "    {to} ct state established,related accept")?;
            // A connection from before the rules, which conntrack doesn't know.
            writeln!(formatter, "    {to} socket wildcard 0 accept")?;
            // Passed on once already, so the connection is over.
            let neighbors: Vec<_> = passing.neighbors.iter().map(String::as_str).collect();
            writeln!(
                formatter,
                "    {to} ether saddr {{ {} }} accept",
                neighbors.join(", ")
            )?;
            writeln!(
                formatter,
                "    {to} counter name {} dup to {next} device \"{device}\" drop",
                counter(**address)
            )?;
        }

        writeln!(formatter, "  }}")?;
        writeln!(formatter, "  chain guard {{")?;
        writeln!(
            formatter,
            "    type filter hook input priority filter; policy accept;"
        )?;
        // The edge checks itself at the address, and the answers go to any port.
        writeln!(formatter, "    iif lo accept")?;
        let icmp = if family == "ip" { "icmp" } else { "ipv6-icmp" };
        for (address, _) in addresses {
            writeln!(
                formatter,
                "    {family} daddr {address} tcp dport {port} accept"
            )?;
            writeln!(
                formatter,
                "    {family} daddr {address} meta l4proto {icmp} accept"
            )?;
            writeln!(formatter, "    {family} daddr {address} drop")?;
        }

        writeln!(formatter, "  }}")?;
        writeln!(formatter, "}}")
    }
}

fn family_of(address: &IpAddr) -> &'static str {
    if address.is_ipv4() { "ip" } else { "ip6" }
}

fn counter(address: IpAddr) -> String {
    format!("passed_{}", name_part(address))
}

// How many packets of unknown connections went to another edge, by address.
pub(crate) fn passed(addresses: impl Iterator<Item = IpAddr>) -> Result<BTreeMap<IpAddr, u64>> {
    let listed = command::nft_list(Namespace::Current, &["counters"])?;
    let counted: BTreeMap<&str, u64> = listed
        .counters()
        .filter(|counter| counter.table == TABLE)
        .map(|counter| (counter.name.as_str(), counter.packets))
        .collect();
    Ok(addresses
        .filter_map(|address| {
            let packets = counted.get(counter(address).as_str())?;
            Some((address, *packets))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_the_rules_pass_on_what_no_connection_here_owns() -> Result {
        let mut rules = Rules::new(443);
        let (web, other): (IpAddr, IpAddr) = ("203.0.113.10".parse()?, "2001:db8:ff::10".parse()?);
        rules.add(
            web,
            Passing {
                neighbors: ["02:00:00:00:00:02".to_owned()].into(),
                target: Some(Target {
                    address: "10.8.0.2".parse()?,
                    device: "priv0".to_owned(),
                }),
            },
        );
        rules.add(other, Passing::default());
        let script = Script {
            rules: &rules,
            passed: &[(web, 7)].into(),
        };
        assert_eq!(script.to_string(), include_str!("testdata/rules.nft"));
        Ok(())
    }
}
