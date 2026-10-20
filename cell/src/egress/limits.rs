//! Build-time network budgets shared by enforcement, admission, and probes.

use std::io;

#[derive(Debug, serde::Deserialize)]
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
    pub fn load() -> io::Result<Self> {
        serde_json::from_str(include_str!("../../../network/limits.json")).map_err(io::Error::other)
    }

    pub fn policy(&self, template: &str) -> String {
        [
            ("MAX_CONNECTIONS", self.max_connections),
            (
                "NEW_CONNECTIONS_PER_SECOND",
                self.new_connections_per_second,
            ),
            ("NEW_CONNECTION_BURST", self.new_connection_burst),
            ("PACKETS_PER_SECOND", self.packets_per_second),
            ("PACKET_BURST", self.packet_burst),
            ("BYTES_PER_SECOND", self.bytes_per_second),
            ("BYTE_BURST_EXTRA", self.byte_burst_extra),
        ]
        .into_iter()
        .fold(template.to_owned(), |text, (name, value)| {
            text.replace(&format!("@CELL_{name}@"), &value.to_string())
        })
    }

    pub fn memory_mib(&self) -> u64 {
        (u64::from(self.dns_tcp_workers) + 2) * u64::from(self.dns_address_space_mib)
            + u64::from(self.kernel_memory_mib)
    }
}
