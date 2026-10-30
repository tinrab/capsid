//! Admission promises derived from the same limits used by network owners.

use crate::{Config, Result, local::LOCAL_FRAME_BYTES};
use serde::{Deserialize, Serialize};

pub(crate) const MIB: u64 = 1024 * 1024;
pub(crate) const INTERNAL_STREAMS: usize = 16;
pub(crate) const STREAM_WINDOW_BYTES: usize = 256 * 1024;
pub(crate) const GOSSIP_CONTROL_BYTES: usize = 16 * 1024;
const RUNTIME_MIB: u64 = 64;

/// Host memory promised to one running peer runtime from its configured limits.
/// The runtime uses the embedding process and starts no helper process or VM.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryReservation {
    /// Resource calculation contract.
    pub version: u32,
    /// Total reserved host memory, rounded up to MiB.
    pub memory_mib: u64,
}

impl MemoryReservation {
    /// Reject unsupported or impossible capacity observations at a host boundary.
    pub fn validate(self, total_mib: u64) -> bool {
        self.version == crate::MEMORY_RESERVATION_VERSION
            && (RUNTIME_MIB..=total_mib).contains(&self.memory_mib)
    }
}

impl Config {
    /// Reserve connection windows, frame handling, local clients, queues and gossip.
    /// Includes runtime overhead; callers still retain their ordinary host headroom.
    pub fn memory_reservation(&self) -> Result<MemoryReservation> {
        self.validate()?;
        Ok(reservation(self))
    }
}

pub(crate) fn reservation(config: &Config) -> MemoryReservation {
    let limits = &config.limits;
    let streams = (limits.streams + limits.management_streams) as u64;
    // Every established connection can hold a full bounded Yamux receive window.
    // Allow a second copy for decoding and two MiB of connection/socket overhead.
    let window = (streams + INTERNAL_STREAMS as u64) * STREAM_WINDOW_BYTES as u64;
    let connections = u64::from(limits.connections) * (2 * window + 2 * MIB);
    // Pending inbound and outbound Noise negotiations each have their own budget.
    let handshakes = 2 * u64::from(limits.connections) * MIB;
    // Local JSON bytes, decoded values, serialization and frame copies can coexist.
    let clients = limits.commands
        + if config.management.is_some() {
            limits.management_streams
        } else {
            0
        };
    let local = clients as u64 * LOCAL_FRAME_BYTES as u64 * 4;
    let frames = streams * (2 * limits.frame_bytes as u64 + MIB);
    let commands = limits.commands as u64 * limits.gossip_bytes as u64;
    // Both incoming gossip and local publication have a separate global rate.
    // Retain 30 seconds for the duplicate cache plus queued events and validation.
    let gossip_cache = (60 * u64::from(limits.gossip_per_second)
        + limits.events as u64
        + limits.validations as u64 * 2)
        * (limits.gossip_bytes as u64 + 1024)
        * 4;
    // Gossipsub 0.50.1 also has a fixed 20,000-entry control queue per peer.
    // Include that queue, our configured data queue, and initial topic notices.
    let gossip_queues = config.peers.len() as u64
        * (20_000 + limits.commands as u64 + config.topics.len() as u64)
        * ((limits.gossip_bytes as u64 + 1024).max(GOSSIP_CONTROL_BYTES as u64)
            + limits.events as u64 * 32)
        * 4;
    let gossip = if config.topics.is_empty() {
        0
    } else {
        gossip_cache + gossip_queues
    };
    let relay = config.relay_server.as_ref().map_or(0, |limits| {
        (limits.circuits + limits.reservations) as u64 * MIB
    });
    MemoryReservation {
        version: crate::MEMORY_RESERVATION_VERSION,
        memory_mib: RUNTIME_MIB
            + (connections + handshakes + local + frames + commands + gossip + relay).div_ceil(MIB),
    }
}
