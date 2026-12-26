use std::ops::{Add, AddAssign};

use capsid_core::units::{GIB, MIB, mib};
use capsid_egress::gateway;
use capsid_model::{EgressPolicy, Resources, Runtime, placement::Resource, volume};
use capsid_runtime::docker;

use crate::Demand;

const HEADROOM_MIB: u64 = 512;

const RELIEF_PART: u64 = 10;

const MAX_RELIEF_MIB: u64 = GIB / MIB;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reservations {
    pub memory_mib: u64,

    // What instances may take beyond the memory that they reserved.
    pub burst_mib: u64,

    pub disk_bytes: u64,
}

impl Reservations {
    pub fn fits_memory(self, available_mib: u64, needed_mib: u64) -> bool {
        self.memory_mib
            .checked_add(needed_mib)
            .and_then(|total| total.checked_add(HEADROOM_MIB))
            .is_some_and(|total| total <= available_mib)
    }

    pub fn fits_disk(self, available_bytes: u64, needed_bytes: u64) -> bool {
        self.disk_bytes
            .checked_add(needed_bytes)
            .and_then(|total| total.checked_add(mib(HEADROOM_MIB)))
            .is_some_and(|total| total <= available_bytes)
    }
}

impl Add for Reservations {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            memory_mib: self.memory_mib.saturating_add(other.memory_mib),
            burst_mib: self.burst_mib.saturating_add(other.burst_mib),
            disk_bytes: self.disk_bytes.saturating_add(other.disk_bytes),
        }
    }
}

impl AddAssign for Reservations {
    fn add_assign(&mut self, other: Self) {
        *self = *self + other;
    }
}

// The memory a worker may promise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    // What reservations may add up to.
    pub memory_mib: u64,

    // What the sizes of instances may add up to; more than `memory_mib` where
    // the operator lets the worker promise its memory more than once.
    pub sizes_mib: u64,

    // What instances have now beyond the memory that they reserved.
    pub granted_mib: u64,

    pub available_mib: u64,

    pub checkpoint_free_bytes: u64,
}

impl Room {
    pub fn overcommits(self) -> bool {
        self.sizes_mib > self.memory_mib
    }

    // What nobody gets, which lets an instance that falls asleep to make room
    // run its last steps.
    pub fn headroom_mib(self) -> u64 {
        if self.overcommits() {
            (self.memory_mib / RELIEF_PART).clamp(HEADROOM_MIB, MAX_RELIEF_MIB)
        } else {
            HEADROOM_MIB
        }
    }

    // What is left once an instance gets `granted_mib` beyond what it reserves.
    #[must_use]
    pub fn with_grant(self, granted_mib: u64) -> Self {
        Self {
            granted_mib: self.granted_mib.saturating_add(granted_mib),
            available_mib: self.available_mib.saturating_sub(granted_mib),
            ..self
        }
    }

    // What is short once the worker holds `total`, `needed` of it new. Every
    // instance that reserves less than its size must be able to fall asleep,
    // so checkpoints need room for what they all may take.
    pub fn shortage(self, total: Reservations, needed: Reservations) -> Option<Resource> {
        let overcommits = self.overcommits();
        let sizes = total.memory_mib.saturating_add(total.burst_mib);
        let now = if overcommits {
            needed.memory_mib
        } else {
            needed.memory_mib.saturating_add(needed.burst_mib)
        };
        let fits = |held: u64, most: u64| {
            held.checked_add(self.headroom_mib())
                .is_some_and(|held| held <= most)
        };
        if !fits(
            total.memory_mib.saturating_add(self.granted_mib),
            self.memory_mib,
        ) || !fits(sizes, self.sizes_mib)
            || !Reservations::default().fits_memory(self.available_mib, now)
        {
            Some(Resource::Memory)
        } else if overcommits && mib(total.burst_mib) > self.checkpoint_free_bytes {
            Some(Resource::Disk)
        } else {
            None
        }
    }
}

pub const SUPERVISOR_MEMORY_MIB: u64 = 128;

const CONTAINER_SUPERVISOR_MEMORY_MIB: u64 = 32;

const GVISOR_SUPERVISOR_MEMORY_MIB: u64 = 96;

const PRIVATE_GATEWAY_MEMORY_MIB: u64 = 64;

pub const PUBLISHER_MEMORY_MIB: u64 = 32;

pub const EGRESS_AUTHORITY_MEMORY_MIB: u64 = 64;

pub const VOLUME_PROVISIONING_MEMORY_MIB: u64 = 2 * volume::PROVISIONER_MEMORY_MIB;

#[derive(Debug, Clone, Copy)]
pub struct Footprint<'a> {
    pub resources: &'a Resources,

    pub egress: EgressPolicy,

    pub private_network: bool,

    pub runtime: Runtime,
}

impl<'a> From<&'a Demand> for Footprint<'a> {
    fn from(demand: &'a Demand) -> Self {
        Self {
            resources: &demand.resources,
            egress: demand.egress,
            private_network: demand.private_network,
            runtime: demand.runtime,
        }
    }
}

impl Footprint<'_> {
    pub fn supervisor_memory_mib(&self) -> u64 {
        match self.runtime {
            Runtime::Firecracker => SUPERVISOR_MEMORY_MIB,
            Runtime::Gvisor => GVISOR_SUPERVISOR_MEMORY_MIB,
            Runtime::Docker | Runtime::Host => CONTAINER_SUPERVISOR_MEMORY_MIB,
        }
    }

    // A networked container has a second container that holds its namespace.
    fn holder_memory_mib(&self) -> u64 {
        match self.runtime {
            Runtime::Firecracker | Runtime::Gvisor | Runtime::Host => 0,
            Runtime::Docker => docker::HOLDER_MEMORY_MIB,
        }
    }

    // Whether the instance has a network of its own on the worker.
    fn networked(&self) -> bool {
        self.runtime != Runtime::Host && (self.egress != EgressPolicy::None || self.private_network)
    }

    // What the instance has for sure, with what runs beside it.
    fn memory_mib(&self, supervisor_mib: u64, network_mib: u64) -> u64 {
        u64::from(self.resources.reserved_memory_mib())
            .saturating_add(supervisor_mib)
            .saturating_add(if self.private_network {
                PRIVATE_GATEWAY_MEMORY_MIB
            } else {
                0
            })
            .saturating_add(if self.networked() {
                network_mib.saturating_add(self.holder_memory_mib())
            } else {
                0
            })
            .saturating_add(if self.egress.policy().is_some() {
                gateway::MEMORY_MIB
            } else {
                0
            })
    }

    pub fn reservations(&self, supervisor_mib: u64, network_mib: u64) -> Reservations {
        Reservations {
            memory_mib: self.memory_mib(supervisor_mib, network_mib),
            burst_mib: self.resources.burst_memory_mib().into(),
            disk_bytes: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MEMORY_MIB: u64 = 16_384;

    const RESERVING: Reservations = Reservations {
        memory_mib: 512,
        burst_mib: 1536,
        disk_bytes: 0,
    };

    const FULL: Reservations = Reservations {
        memory_mib: 2048,
        burst_mib: 0,
        disk_bytes: 0,
    };

    fn room(overcommit: u64) -> Room {
        Room {
            memory_mib: MEMORY_MIB,
            sizes_mib: MEMORY_MIB * overcommit,
            granted_mib: 0,
            available_mib: MEMORY_MIB,
            checkpoint_free_bytes: mib(MEMORY_MIB * overcommit),
        }
    }

    fn fill(room: Room, mut held: Reservations, each: Reservations) -> (u64, Reservations) {
        let mut count = 0;
        while room.shortage(held + each, each).is_none() {
            held += each;
            count += 1;
        }
        (count, held)
    }

    #[test]
    fn test_reserves_fill_a_host_up_to_its_ratio_and_never_take_what_others_reserved() {
        // Without overcommit, a reserve changes nothing.
        assert_eq!(fill(room(1), Reservations::default(), RESERVING).0, 7);
        assert_eq!(fill(room(1), Reservations::default(), FULL).0, 7);

        let (count, held) = fill(room(3), Reservations::default(), RESERVING);
        assert_eq!(count, 23);
        assert!(held.memory_mib + held.burst_mib <= 3 * MEMORY_MIB);
        // With a higher ratio, what they reserved is what fills the host.
        let (count, held) = fill(room(16), Reservations::default(), RESERVING);
        assert_eq!(count, 30);
        assert!(held.memory_mib <= MEMORY_MIB);

        // A full reservation has its memory, whatever the others were granted.
        let (_, held) = fill(room(16), FULL, RESERVING);
        assert!(held.memory_mib <= MEMORY_MIB);
        let granted = room(16).with_grant(MEMORY_MIB - 2 * FULL.memory_mib);
        assert_eq!(granted.shortage(FULL, FULL), None);
        assert_eq!(
            granted.shortage(FULL + FULL, FULL),
            Some(Resource::Memory),
            "what others were granted was promised again"
        );
    }

    #[test]
    fn test_a_worker_takes_no_more_than_its_checkpoints_have_room_for() {
        let room = Room {
            checkpoint_free_bytes: mib(4 * RESERVING.burst_mib),
            ..room(16)
        };
        let (count, held) = fill(room, Reservations::default(), RESERVING);
        assert_eq!(count, 4);
        assert_eq!(
            room.shortage(held + RESERVING, RESERVING),
            Some(Resource::Disk)
        );
        assert_eq!(room.shortage(held + FULL, FULL), None);
    }
}
