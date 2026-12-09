mod capacity;

use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use capsid_error::{Error, Result};
use capsid_model::InstanceSpec;
use capsid_network as network;
use capsid_p2p::MemoryReservation;
use capsid_placement::{
    Demand,
    reservation::{Footprint, Reservations},
};
use rustix::fs::{self, FallocateFlags};

// What the worker holds back from new admissions besides the instances it already runs.
pub(crate) struct Admission {
    pub(crate) auxiliary: Option<Reservations>,
    pub(crate) volumes: Option<Reservations>,
    pub(crate) publication_memory_mib: u64,
    pub(crate) peer_network: Option<MemoryReservation>,
    pub(crate) uploads: UploadBudget,
    pub(crate) acquisitions: Reservations,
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

    pub(crate) fn claim(&self, bytes: u64, reserved: u64) -> Result<UploadAllocation> {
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

pub struct UploadAllocation {
    pending: Arc<AtomicU64>,
    bytes: u64,
    reserved: u64,
}

impl UploadAllocation {
    pub fn preallocate(self, file: &File) -> Result<()> {
        fs::fallocate(file, FallocateFlags::empty(), 0, self.bytes)?;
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

pub(crate) fn footprint_memory_mib(footprint: &Footprint<'_>) -> Result<u64> {
    Ok(footprint.memory_mib(
        footprint.supervisor_memory_mib(),
        network::Budget::load()?.memory_mib(),
    ))
}

pub fn reserved_memory_mib(spec: &InstanceSpec) -> Result<u64> {
    footprint_memory_mib(&Footprint::from(&Demand::from(spec)))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_staging_promise_becomes_a_fully_allocated_file_before_it_is_released() -> Result {
        let budget = UploadBudget::default();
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
        let budget = UploadBudget::default();
        let retained = budget.claim(4096, 4096)?;
        let failed = budget.claim(8192, 8192)?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("read-only");
        fs::write(&path, b"")?;
        let file = File::open(path)?;
        assert!(failed.preallocate(&file).is_err());
        assert_eq!(budget.reservations().disk_bytes, 4096);
        drop(retained);
        assert_eq!(budget.reservations().disk_bytes, 0);
        Ok(())
    }
}
