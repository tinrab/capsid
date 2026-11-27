mod capacity;

use std::{
    fs::File,
    ops::{Add, AddAssign},
    os::unix::fs::MetadataExt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use cell_model::{EgressPolicy, InstanceSpec, Isolation, Launch, Resources, Runtime};

use crate::{
    error::{Error, Result},
    netns,
};

const HEADROOM_MIB: u64 = 512;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reservations {
    pub memory_mib: u64,
    pub disk_bytes: u64,
}

impl Reservations {
    pub(crate) fn fits_memory(self, available_mib: u64, needed_mib: u64) -> bool {
        self.memory_mib
            .checked_add(needed_mib)
            .and_then(|total| total.checked_add(HEADROOM_MIB))
            .is_some_and(|total| total <= available_mib)
    }

    pub(crate) fn fits_disk(self, available_bytes: u64, needed_bytes: u64) -> bool {
        self.disk_bytes
            .checked_add(needed_bytes)
            .and_then(|total| total.checked_add(HEADROOM_MIB * 1024 * 1024))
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

// What the worker holds back from new admissions besides the instances it already runs.
pub(crate) struct Admission {
    pub auxiliary: Option<Reservations>,
    pub volumes: Option<Reservations>,
    pub publication_memory_mib: u64,
    pub peer_network: Option<cell_p2p::MemoryReservation>,
    pub uploads: UploadBudget,
    pub acquisitions: Reservations,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            auxiliary: Some(Reservations::default()),
            volumes: Some(Reservations::default()),
            publication_memory_mib: 0,
            peer_network: None,
            uploads: UploadBudget::default(),
            acquisitions: Reservations::default(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct HostMemory {
    pub total_mib: u64,
    pub available_mib: u64,
}

pub(crate) fn host_memory() -> Result<HostMemory> {
    let memory = std::fs::read_to_string("/proc/meminfo")?;
    let field = |name: &str| -> Result<u64> {
        memory
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.split_whitespace().next())
            .and_then(|value| value.parse::<u64>().ok())
            .map(|kb| kb / 1024)
            .ok_or_else(|| Error::internal(format!("host memory information has no valid {name}")))
    };
    Ok(HostMemory {
        total_mib: field("MemTotal:")?,
        available_mib: field("MemAvailable:")?,
    })
}

#[derive(Default)]
pub(crate) struct UploadBudget {
    pending: Arc<AtomicU64>,
}

impl UploadBudget {
    pub(crate) fn reservations(&self) -> Reservations {
        Reservations {
            memory_mib: 0,
            disk_bytes: self.pending.load(Ordering::Acquire),
        }
    }

    pub(crate) fn claim(&mut self, bytes: u64, reserved: u64) -> Result<UploadAllocation> {
        let mut current = self.pending.load(Ordering::Acquire);
        loop {
            let updated = current
                .checked_add(reserved)
                .ok_or_else(|| Error::internal("upload reservation overflow"))?;
            match self.pending.compare_exchange_weak(
                current,
                updated,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
        Ok(UploadAllocation {
            pending: Arc::clone(&self.pending),
            bytes,
            reserved,
        })
    }
}

pub(crate) struct UploadAllocation {
    pending: Arc<AtomicU64>,
    bytes: u64,
    reserved: u64,
}

impl UploadAllocation {
    pub(crate) fn preallocate(self, file: &File) -> Result<()> {
        rustix::fs::fallocate(file, rustix::fs::FallocateFlags::empty(), 0, self.bytes)?;
        file.sync_all()?;
        let metadata = file.metadata()?;
        if metadata.len() != self.bytes || metadata.blocks().saturating_mul(512) < self.bytes {
            return Err(Error::internal(
                "artifact staging did not retain its full physical allocation",
            ));
        }
        // Dropping self releases only a future promise. The allocated blocks
        // already reduce free space before an admission reader can observe zero.
        Ok(())
    }
}

impl Drop for UploadAllocation {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.reserved, Ordering::AcqRel);
    }
}

pub(crate) const SUPERVISOR_MEMORY_MIB: u64 = 128;

const CONTAINER_SUPERVISOR_MEMORY_MIB: u64 = 32;

const GVISOR_SUPERVISOR_MEMORY_MIB: u64 = 96;

const PRIVATE_GATEWAY_MEMORY_MIB: u64 = 64;

pub(crate) const PUBLISHER_MEMORY_MIB: u64 = 32;

pub(crate) const EGRESS_AUTHORITY_MEMORY_MIB: u64 = 64;

pub(crate) const VOLUME_PROVISIONING_MEMORY_MIB: u64 =
    2 * cell_model::volume::PROVISIONER_MEMORY_MIB;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Footprint<'a> {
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
    fn supervisor_memory_mib(&self) -> u64 {
        match (self.runtime, self.isolation) {
            (Runtime::Firecracker, _) => SUPERVISOR_MEMORY_MIB,
            (Runtime::Docker, Isolation::Standard) => CONTAINER_SUPERVISOR_MEMORY_MIB,
            (Runtime::Docker, Isolation::Gvisor) => GVISOR_SUPERVISOR_MEMORY_MIB,
        }
    }

    pub(crate) fn reserved_memory_mib(&self) -> Result<u64> {
        Ok(self.memory_mib(
            self.supervisor_memory_mib(),
            netns::Budget::load()?.memory_mib(),
        ))
    }

    pub(crate) fn memory_mib(&self, supervisor_mib: u64, network_mib: u64) -> u64 {
        u64::from(self.resources.memory_mib)
            .saturating_add(supervisor_mib)
            .saturating_add(if self.private_network {
                PRIVATE_GATEWAY_MEMORY_MIB
            } else {
                0
            })
            .saturating_add(
                if self.egress != EgressPolicy::None || self.private_network {
                    network_mib
                } else {
                    0
                },
            )
            .saturating_add(if self.egress.policy().is_some() {
                cell_egress::gateway::MEMORY_MIB
            } else {
                0
            })
    }
}

pub(crate) fn reserved_memory_mib(spec: &InstanceSpec) -> Result<u64> {
    Footprint::from(spec).reserved_memory_mib()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_staging_promise_becomes_a_fully_allocated_file_before_it_is_released() -> Result {
        let mut budget = UploadBudget::default();
        let claim = budget.claim(4097, 8192)?;
        assert_eq!(budget.reservations().disk_bytes, 8192);
        let file = tempfile::tempfile()?;
        claim.preallocate(&file)?;
        assert_eq!(budget.reservations().disk_bytes, 0);
        assert_eq!(file.metadata()?.len(), 4097);
        assert!(file.metadata()?.blocks() * 512 >= 4097);
        Ok(())
    }

    #[test]
    fn test_failed_allocation_abandons_only_its_own_future_promise() -> Result {
        let mut budget = UploadBudget::default();
        let retained = budget.claim(4096, 4096)?;
        let failed = budget.claim(8192, 8192)?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("read-only");
        std::fs::write(&path, b"")?;
        let file = File::open(path)?;
        assert!(failed.preallocate(&file).is_err());
        assert_eq!(budget.reservations().disk_bytes, 4096);
        drop(retained);
        assert_eq!(budget.reservations().disk_bytes, 0);
        Ok(())
    }

    #[test]
    fn test_application_and_builder_promises_share_the_inclusive_headroom_boundary() {
        let applications = Reservations {
            memory_mib: 256,
            disk_bytes: 64 * 1024 * 1024,
        };
        let builders = Reservations {
            memory_mib: 384,
            disk_bytes: 2048 * 1024 * 1024,
        };
        let reserved = applications + builders;
        assert!(!reserved.fits_memory(1407, 256));
        assert!(reserved.fits_memory(1408, 256));
        let disk = (64 + 2048 + 128 + HEADROOM_MIB) * 1024 * 1024;
        assert!(!reserved.fits_disk(disk - 1, 128 * 1024 * 1024));
        assert!(reserved.fits_disk(disk, 128 * 1024 * 1024));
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
