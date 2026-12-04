use std::{collections::BTreeSet, net::Ipv4Addr, sync::LazyLock};

use ipnet::Ipv4Net;
use serde::Deserialize;

use crate::error::{Error, Result};

const BLOCKED: &str = include_str!("../../../network/blocked4.nft");
const EGRESS: &str = include_str!("../../../network/egress.nft");
const EGRESS_PROTECTED: &str = include_str!("../../../network/egress-protected.nft");
const EGRESS_PROXY: &str = include_str!("../../../network/egress-proxy.nft");
const EGRESS_SERVICES: &str = include_str!("../../../network/egress-services.nft");
const PRIVATE: &str = include_str!("../../../network/private.nft");
const PRIVATE_PROXY: &str = include_str!("../../../network/private-proxy.nft");
const NODE: &str = include_str!("../../../network/node.nft");
const PROTECTION: &str = include_str!("../../../network/protection.nft");

static BUDGET: LazyLock<serde_json::Result<Budget>> =
    LazyLock::new(|| serde_json::from_str(include_str!("../../../network/limits.json")));

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Budget {
    pub max_connections: u32,
    pub new_connections_per_second: u32,
    pub new_connection_burst: u32,
    pub packets_per_second: u32,
    pub packet_burst: u32,
    pub bytes_per_second: u32,
    pub byte_burst_extra: u32,
    pub dns_tcp_workers: u32,
    pub dns_address_space_mib: u32,
    pub dns_descriptors: u32,
    pub kernel_memory_mib: u32,
}

impl Budget {
    pub(crate) fn load() -> Result<&'static Self> {
        BUDGET
            .as_ref()
            .map_err(|_| Error::internal("embedded network limits are invalid"))
    }

    fn render(&self, template: &str) -> String {
        render(
            template,
            &[
                ("MAX_CONNECTIONS", &self.max_connections.to_string()),
                (
                    "NEW_CONNECTIONS_PER_SECOND",
                    &self.new_connections_per_second.to_string(),
                ),
                (
                    "NEW_CONNECTION_BURST",
                    &self.new_connection_burst.to_string(),
                ),
                ("PACKETS_PER_SECOND", &self.packets_per_second.to_string()),
                ("PACKET_BURST", &self.packet_burst.to_string()),
                ("BYTES_PER_SECOND", &self.bytes_per_second.to_string()),
                ("BYTE_BURST_EXTRA", &self.byte_burst_extra.to_string()),
            ],
        )
    }

    pub(crate) fn memory_mib(&self) -> u64 {
        (u64::from(self.dns_tcp_workers) + 2) * u64::from(self.dns_address_space_mib)
            + u64::from(self.kernel_memory_mib)
    }
}

// Replaces each `@CAPSID_<NAME>@` placeholder in a policy template.
fn render(template: &str, values: &[(&str, &str)]) -> String {
    values
        .iter()
        .fold(template.to_owned(), |text, (name, value)| {
            text.replace(&format!("@CAPSID_{name}@"), value)
        })
}

fn elements(addresses: &BTreeSet<Ipv4Addr>) -> String {
    addresses
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn blocked_networks() -> Result<Vec<Ipv4Net>> {
    let invalid = || Error::internal("invalid embedded destination policy");
    let value = BLOCKED
        .split_once("= {")
        .and_then(|(_, rest)| rest.split_once('}'))
        .map(|(value, _)| value)
        .ok_or_else(invalid)?;
    value
        .split(',')
        .map(|network| {
            network
                .trim()
                .parse()
                .map_err(|error| invalid().with_source(error))
        })
        .collect()
}

pub(crate) struct Node<'a> {
    pub table: &'a str,
    pub owner: &'a str,
    pub interface: &'a str,
    pub uplink: &'a str,
    pub peer: Ipv4Addr,
    pub protected: &'a BTreeSet<Ipv4Addr>,
}

impl Node<'_> {
    pub(crate) fn render(&self) -> String {
        let peer = self.peer.to_string();
        let body = render(
            NODE,
            &[
                ("TABLE", self.table),
                ("OWNER", self.owner),
                ("INTERFACE", self.interface),
                ("UPLINK", self.uplink),
                ("PEER", &peer),
                ("PROTECTED", &elements(self.protected)),
            ],
        );
        format!("{BLOCKED}\n{body}")
    }
}

pub(crate) struct Instance<'a> {
    pub public: bool,
    pub proxy: bool,
    pub services: bool,
    pub protected: &'a BTreeSet<Ipv4Addr>,
}

impl Instance<'_> {
    pub(crate) fn render(&self) -> Result<String> {
        let budget = Budget::load()?;
        let mut parts = Vec::new();
        if self.public {
            parts.push(BLOCKED.to_owned());
            parts.push(budget.render(EGRESS));
            parts.push(render(
                EGRESS_PROTECTED,
                &[("PROTECTED", &elements(self.protected))],
            ));
            if self.proxy {
                parts.push(EGRESS_PROXY.to_owned());
            }

            if self.services {
                parts.push(EGRESS_SERVICES.to_owned());
            }
        } else {
            parts.push(budget.render(PRIVATE));
            if self.proxy {
                parts.push(PRIVATE_PROXY.to_owned());
            }
        }
        Ok(parts.join("\n"))
    }
}

pub(crate) fn protection(table: &str, protected: &BTreeSet<Ipv4Addr>) -> String {
    render(
        PROTECTION,
        &[("TABLE", table), ("PROTECTED", &elements(protected))],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_embedded_limits_parse() {
        assert!(Budget::load().is_ok());
    }

    #[test]
    fn test_templates_leave_no_placeholders() -> Result {
        let protected = BTreeSet::from([Ipv4Addr::new(192, 0, 2, 1)]);
        let node = Node {
            table: "capsid_example",
            owner: "capsid:boot:attempt",
            interface: "ce0123",
            uplink: "eth0",
            peer: Ipv4Addr::new(100, 127, 0, 2),
            protected: &protected,
        }
        .render();
        let mut rendered = vec![node, protection("capsid_example", &protected)];
        for public in [false, true] {
            rendered.push(
                Instance {
                    public,
                    proxy: true,
                    services: true,
                    protected: &protected,
                }
                .render()?,
            );
        }
        for text in rendered {
            assert!(!text.contains("@CAPSID_"), "{text}");
        }
        assert_eq!(blocked_networks()?.len(), 14);
        Ok(())
    }
}
