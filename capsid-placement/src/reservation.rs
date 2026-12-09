use std::ops::{Add, AddAssign};

use capsid_core::units::mib;
use capsid_model::{EgressPolicy, InstanceSpec, Isolation, Launch, Resources, Runtime, volume};
use capsid_runtime::docker;

const HEADROOM_MIB: u64 = 512;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reservations {
    pub memory_mib: u64,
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
            disk_bytes: self.disk_bytes.saturating_add(other.disk_bytes),
        }
    }
}

impl AddAssign for Reservations {
    fn add_assign(&mut self, other: Self) {
        *self = *self + other;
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
    pub isolation: Isolation,
}

impl<'a> From<&'a InstanceSpec> for Footprint<'a> {
    fn from(spec: &'a InstanceSpec) -> Self {
        Self {
            resources: &spec.resources,
            egress: spec.egress,
            private_network: spec.private_network.is_some(),
            runtime: spec.runtime,
            isolation: spec.isolation,
        }
    }
}

impl<'a> From<&'a Launch> for Footprint<'a> {
    fn from(launch: &'a Launch) -> Self {
        Self {
            resources: &launch.resources,
            egress: launch.egress,
            private_network: launch.private_network.is_some(),
            runtime: launch.runtime,
            isolation: launch.isolation,
        }
    }
}

impl Footprint<'_> {
    pub fn supervisor_memory_mib(&self) -> u64 {
        match (self.runtime, self.isolation) {
            (Runtime::Firecracker, _) => SUPERVISOR_MEMORY_MIB,
            (Runtime::Docker | Runtime::Host, Isolation::Standard) => {
                CONTAINER_SUPERVISOR_MEMORY_MIB
            }
            (Runtime::Docker | Runtime::Host, Isolation::Gvisor) => GVISOR_SUPERVISOR_MEMORY_MIB,
        }
    }

    // A networked container has a second container that holds its namespace.
    fn holder_memory_mib(&self) -> u64 {
        match self.runtime {
            Runtime::Firecracker | Runtime::Host => 0,
            Runtime::Docker => docker::HOLDER_MEMORY_MIB,
        }
    }

    pub fn memory_mib(&self, supervisor_mib: u64, network_mib: u64) -> u64 {
        u64::from(self.resources.memory_mib)
            .saturating_add(supervisor_mib)
            .saturating_add(if self.private_network {
                PRIVATE_GATEWAY_MEMORY_MIB
            } else {
                0
            })
            .saturating_add(
                if self.egress != EgressPolicy::None || self.private_network {
                    network_mib.saturating_add(self.holder_memory_mib())
                } else {
                    0
                },
            )
            .saturating_add(if self.egress.policy().is_some() {
                capsid_egress::gateway::MEMORY_MIB
            } else {
                0
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_application_and_builder_promises_share_the_inclusive_headroom_boundary() {
        let applications = Reservations {
            memory_mib: 256,
            disk_bytes: mib(64),
        };
        let builders = Reservations {
            memory_mib: 384,
            disk_bytes: mib(2048),
        };
        let reserved = applications + builders;
        assert!(!reserved.fits_memory(1407, 256));
        assert!(reserved.fits_memory(1408, 256));
        let disk = mib(64 + 2048 + 128 + HEADROOM_MIB);
        assert!(!reserved.fits_disk(disk - 1, mib(128)));
        assert!(reserved.fits_disk(disk, mib(128)));
    }

    #[test]
    fn test_overflow_cannot_make_an_unrepresentable_reservation_fit() {
        let reserved = Reservations {
            memory_mib: u64::MAX,
            disk_bytes: u64::MAX,
        } + Reservations {
            memory_mib: 1,
            disk_bytes: 1,
        };
        assert!(!reserved.fits_memory(u64::MAX, 0));
        assert!(!reserved.fits_disk(u64::MAX, 0));
    }
}
