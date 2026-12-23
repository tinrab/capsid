use std::{collections::BTreeSet, net::Ipv4Addr, sync::LazyLock};

use capsid_attempt::network::BLOCKED;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use serde::Deserialize;

// The table and set names that `rules/node.nft` and `rules/protection.nft`
// declare; ownership checks and slot selection look them up by these names.
pub(crate) const TABLE_PREFIX: &str = "capsid_";

pub(crate) const LEASE_SET: &str = "lease4";

pub(crate) const PROTECTED_SET: &str = "protected4";

const EGRESS: &str = include_str!("../rules/egress.nft");

const EGRESS_PROTECTED: &str = include_str!("../rules/egress-protected.nft");

const EGRESS_PROXY: &str = include_str!("../rules/egress-proxy.nft");

const EGRESS_SERVICES: &str = include_str!("../rules/egress-services.nft");

const PRIVATE: &str = include_str!("../rules/private.nft");

const PRIVATE_PROXY: &str = include_str!("../rules/private-proxy.nft");

const NODE: &str = include_str!("../rules/node.nft");

const PROTECTION: &str = include_str!("../rules/protection.nft");

static BUDGET: LazyLock<serde_json::Result<Budget>> =
    LazyLock::new(|| serde_json::from_str(include_str!("../rules/limits.json")));

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub max_connections: u32,

    pub new_connections_per_second: u32,

    pub new_connection_burst: u32,

    pub packets_per_mib: u32,

    pub packet_burst_per_mib: u32,

    pub byte_burst_per_mib: u32,

    pub dns_tcp_workers: u32,

    pub dns_address_space_mib: u32,

    pub dns_descriptors: u32,

    pub kernel_memory_mib: u32,
}

impl Budget {
    pub fn load() -> Result<&'static Self> {
        BUDGET.as_ref().map_err(|error| {
            Error::internal("embedded network limits are invalid").with_source(error)
        })
    }

    fn render(&self, template: &str, mib_per_second: u32) -> String {
        let scaled = |each: u64| (each * u64::from(mib_per_second)).to_string();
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
                ("PACKETS_PER_SECOND", &scaled(self.packets_per_mib.into())),
                ("PACKET_BURST", &scaled(self.packet_burst_per_mib.into())),
                ("BYTES_PER_SECOND", &scaled(MIB)),
                ("BYTE_BURST_EXTRA", &scaled(self.byte_burst_per_mib.into())),
            ],
        )
    }

    pub fn memory_mib(&self) -> u64 {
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

    pub mib_per_second: u32,
}

impl Instance<'_> {
    pub(crate) fn render(&self) -> Result<String> {
        let budget = Budget::load()?;
        let mut parts = Vec::new();
        if self.public {
            parts.push(BLOCKED.to_owned());
            parts.push(budget.render(EGRESS, self.mib_per_second));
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
            parts.push(budget.render(PRIVATE, self.mib_per_second));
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
    use capsid_attempt::network::blocked_networks;
    use capsid_core::testing::Result;

    use super::*;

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
                    mib_per_second: 64,
                }
                .render()?,
            );
        }
        assert!(rendered[3].contains("limit rate over 67108864 bytes/second"));
        for text in rendered {
            assert!(!text.contains("@CAPSID_"), "{text}");
        }
        assert_eq!(blocked_networks()?.len(), 14);
        Ok(())
    }
}
