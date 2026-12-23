use capsid_core::{
    len_u64,
    units::{KIB, MIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{Config, MEMORY_RESERVATION_VERSION, Result, local::MAX_LOCAL_FRAME_BYTES};

pub(crate) const INTERNAL_STREAMS: usize = 16;

pub(crate) const STREAM_WINDOW_BYTES: usize = bytes_usize(256 * KIB);

pub(crate) const GOSSIP_CONTROL_BYTES: usize = bytes_usize(16 * KIB);

const RUNTIME_MIB: u64 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryReservation {
    pub version: u32,

    pub memory_mib: u64,
}

impl MemoryReservation {
    pub fn fits(self, total_mib: u64) -> bool {
        self.version == MEMORY_RESERVATION_VERSION
            && (RUNTIME_MIB..=total_mib).contains(&self.memory_mib)
    }
}

impl Config {
    pub fn memory_reservation(&self) -> Result<MemoryReservation> {
        self.validate()?;
        Ok(reservation(self))
    }
}

pub(crate) fn reservation(config: &Config) -> MemoryReservation {
    let limits = &config.limits;
    let streams = len_u64(limits.streams + limits.management_streams);
    let frame_bytes = len_u64(limits.frame_bytes);
    let commands = len_u64(limits.commands);
    let events = len_u64(limits.events);
    let gossip_bytes = len_u64(limits.gossip_bytes);
    // Every established connection can hold a full bounded Yamux receive window.
    // Allow a second copy for decoding and two MiB of connection/socket overhead.
    let window = (streams + len_u64(INTERNAL_STREAMS)) * len_u64(STREAM_WINDOW_BYTES);
    let connections = u64::from(limits.connections) * (2 * window + 2 * MIB);
    // Pending inbound and outbound Noise negotiations each have their own budget.
    let handshakes = 2 * u64::from(limits.connections) * MIB;
    // Local JSON bytes, decoded values, serialization and frame copies can coexist.
    let clients = commands
        + if config.management.is_some() {
            len_u64(limits.management_streams)
        } else {
            0
        };
    let local = clients * len_u64(MAX_LOCAL_FRAME_BYTES) * 4;
    let frames = streams * (2 * frame_bytes + MIB);
    let publications = commands * gossip_bytes;
    // Both incoming gossip and local publication have a separate global rate.
    // Retain 30 seconds for the duplicate cache plus queued events and validation.
    let gossip_cache =
        (60 * u64::from(limits.gossip_per_second) + events + len_u64(limits.validations) * 2)
            * (gossip_bytes + 1024)
            * 4;
    // Gossipsub 0.50.1 also has a fixed 20,000-entry control queue per peer.
    // Include that queue, our configured data queue, and initial topic notices.
    let gossip_queues = len_u64(config.peers.len())
        * (20_000 + commands + len_u64(config.topics.len()))
        * ((gossip_bytes + 1024).max(len_u64(GOSSIP_CONTROL_BYTES)) + events * 32)
        * 4;
    let gossip = if config.topics.is_empty() {
        0
    } else {
        gossip_cache + gossip_queues
    };
    let relay = config.relay_server.as_ref().map_or(0, |limits| {
        len_u64(limits.circuits + limits.reservations) * MIB
    });
    MemoryReservation {
        version: MEMORY_RESERVATION_VERSION,
        memory_mib: RUNTIME_MIB
            + (connections + handshakes + local + frames + publications + gossip + relay)
                .div_ceil(MIB),
    }
}
