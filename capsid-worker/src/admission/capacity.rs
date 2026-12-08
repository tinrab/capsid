use std::{fs, io, net::IpAddr, num::NonZeroU64, thread};

use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::{
    Category, Instance, InstanceId, InstanceSpec, ObservedState, PendingReason, Resources, Runtime,
    StartupStage, mib,
    worker::{CleanupState, WorkerRecord},
};
use capsid_network::protection;
use capsid_placement::reservation::{self, EGRESS_AUTHORITY_MEMORY_MIB, Footprint, Reservations};
use capsid_preparation::pull::{ACQUISITION_RESERVATION, AcquisitionAdmission};
use rustix::fs::MetadataExt;

use crate::{
    Worker,
    admission::{self, UploadAllocation, reserved_memory_mib},
    retention::admit_metadata,
};

impl AcquisitionAdmission for Worker {
    fn reserve_acquisitions(&mut self, reservations: Reservations) {
        Worker::reserve_acquisitions(self, reservations);
    }

    fn acquisition_wait(&self, instances: &[Instance]) -> Result<Option<PendingReason>> {
        Worker::acquisition_wait(self, instances)
    }
}

impl Worker {
    // `None` holds every admission back until the helper owners can be read again.
    pub fn reserve_auxiliary(&mut self, reservations: Option<Reservations>) {
        self.admission.auxiliary = reservations;
    }

    pub fn reserve_volumes(&mut self, reservations: Option<Reservations>) {
        self.admission.volumes = reservations;
    }

    pub fn reserve_publications(&mut self, memory_mib: u64) {
        self.admission.publication_memory_mib = memory_mib;
    }

    pub fn reserve_acquisitions(&mut self, reservations: Reservations) {
        self.admission.acquisitions = reservations;
    }

    pub fn auxiliary(&self) -> Option<Reservations> {
        Some(
            self.admission.auxiliary?
                + self.admission.volumes?
                + Reservations {
                    memory_mib: self
                        .admission
                        .peer_network
                        .map_or(0, |reservation| reservation.memory_mib)
                        + if self.egress_authority {
                            EGRESS_AUTHORITY_MEMORY_MIB
                        } else {
                            0
                        },
                    disk_bytes: 0,
                },
        )
    }

    pub(crate) fn reserve_peer_network(
        &mut self,
        reservation: Option<capsid_p2p::MemoryReservation>,
    ) -> Result<()> {
        if let Some(reservation) = reservation {
            let capsid_host::HostMemory {
                total_mib: total,
                available_mib: available,
            } = capsid_host::host_memory()?;
            if !reservation.fits(total) {
                return Err(Error::invalid("invalid peer networking memory reservation"));
            }

            let extra = reservation
                .memory_mib
                .saturating_sub(self.admission.peer_network.map_or(0, |old| old.memory_mib));
            if !Reservations::default().fits_memory(available, extra) {
                return Err(Error::busy("insufficient host memory for peer networking"));
            }
        }

        self.admission.peer_network = reservation;
        Ok(())
    }

    pub fn configure_peer_profile(
        &mut self,
        config: &capsid_p2p::Config,
        all: &[Instance],
    ) -> Result<()> {
        let config = capsid_membership::p2p::normalize_peer_profile(config)?;
        let extra_protection = config.ip_addresses().into_iter().filter_map(|ip| match ip {
            IpAddr::V4(ip) => Some(ip),
            _ => None,
        });
        protection::publish(
            &self.root,
            extra_protection,
            Some(self.network.dns_upstream),
        )?;
        let reservation = config.memory_reservation()?;
        let previous = self.admission.peer_network;
        let extra = reservation
            .memory_mib
            .saturating_sub(previous.map_or(0, |old| old.memory_mib));
        self.admit_capacity(extra, self.reservations(all, None)?, 0)?;
        self.reserve_peer_network(Some(reservation))?;
        if let Err(error) = capsid_membership::p2p::install_peer_profile(&self.root, &config) {
            self.admission.peer_network = previous;
            return Err(error);
        }
        Ok(())
    }

    pub fn acquisition_wait(&self, all: &[Instance]) -> Result<Option<PendingReason>> {
        let Some(auxiliary) = self.auxiliary() else {
            return Ok(Some(PendingReason::ReservationsUnavailable));
        };
        let shared = self.reservations(all, None)?
            + auxiliary
            + Reservations {
                memory_mib: self.admission.publication_memory_mib,
                disk_bytes: 0,
            };
        let needed = ACQUISITION_RESERVATION;
        let capsid_host::HostMemory {
            total_mib: total,
            available_mib: available,
        } = capsid_host::host_memory()?;
        let disk = rustix::fs::statvfs(&self.root)?;
        Ok(
            if !shared.fits_memory(total, needed.memory_mib)
                || !Reservations::default().fits_memory(available, needed.memory_mib)
            {
                Some(PendingReason::MemoryCapacity)
            } else if !shared.fits_disk(
                disk.f_bavail.saturating_mul(disk.f_frsize),
                needed.disk_bytes,
            ) {
                Some(PendingReason::DiskCapacity)
            } else {
                None
            },
        )
    }

    pub fn admit_replacement(&self, footprint: Footprint<'_>, all: &[Instance]) -> Result<()> {
        admit_metadata(&self.root)?;
        self.admit_cpus(footprint.resources, all, None)?;
        self.admit_gpus(footprint.resources, all, None)?;
        self.admit_capacity(
            admission::footprint_memory_mib(&footprint)?,
            self.reservations(all, None)?,
            u64::from(footprint.resources.writable_mib),
        )
    }

    pub fn admit_publication(&self, all: &[Instance], additional_mib: u64) -> Result<()> {
        self.admit_capacity(
            reservation::PUBLISHER_MEMORY_MIB + additional_mib,
            self.reservations(all, None)?,
            0,
        )
    }

    pub fn holds_reservation(&self, instance: &Instance) -> Result<bool> {
        if let Some(record) = self.journal.get(instance.attempt)? {
            if record.instance != instance.id || record.attempt != instance.attempt {
                return Err(Error::internal(
                    "resource reservation changed instance owner",
                ));
            }
            return Ok(record.cleanup == CleanupState::Pending);
        }

        if matches!(
            instance.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                ..
            } | ObservedState::Failed {
                stage: StartupStage::Admission,
                ..
            }
        ) {
            return Ok(self
                .root
                .attempt(instance.attempt)
                .launch_intent()
                .try_exists()?);
        }
        Ok(true)
    }

    pub fn reserve_attempt(&mut self, instance: &Instance) -> Result<()> {
        if let Some(record) = self.journal.get(instance.attempt)? {
            if record.instance != instance.id
                || record.attempt != instance.attempt
                || record.cleanup != CleanupState::Pending
            {
                return Err(Error::internal(
                    "terminated or foreign attempt cannot acquire resources",
                ));
            }
            return Ok(());
        }
        self.journal
            .put(&WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: self.boot.clone(),
                supervisor: None,
                observed: ObservedState::Pending {
                    stage: StartupStage::Preparation,
                    reason: None,
                },
                cleanup: CleanupState::Pending,
            })
            .map_err(Error::from)
    }

    pub fn reservations(
        &self,
        instances: &[Instance],
        exclude: Option<InstanceId>,
    ) -> Result<Reservations> {
        let mut resources = self.admission.uploads.reservations() + self.admission.acquisitions;
        let local = self.journal.node_id()?;
        for instance in instances {
            if instance.worker.is_some_and(|node| node != local)
                || Some(instance.id) == exclude
                || matches!(instance.observed, ObservedState::Removed)
            {
                continue;
            }

            if !self.holds_reservation(instance)? {
                continue;
            }

            let path = self.root.instance(instance.id).private_disk();
            let allocated = match fs::symlink_metadata(path).ignore_not_found()? {
                Some(metadata) if metadata.is_file() => metadata.blocks().saturating_mul(512),
                Some(_) => {
                    return Err(Error::internal(
                        "instance writable backing is not a regular file",
                    ));
                }
                None => 0,
            };
            resources += Reservations {
                memory_mib: reserved_memory_mib(&instance.spec)?,
                disk_bytes: mib(u64::from(instance.spec.resources.writable_mib))
                    .saturating_sub(allocated),
            };
        }
        Ok(resources)
    }

    pub fn reserve_upload(&mut self, bytes: u64, all: &[Instance]) -> Result<UploadAllocation> {
        let auxiliary = self.auxiliary().ok_or_else(|| Error::busy("shared resource reservations are unavailable; retry after node state can be inspected"))?;
        let shared = self.reservations(all, None)? + auxiliary;
        let disk = rustix::fs::statvfs(&self.root)?;
        let block = NonZeroU64::new(disk.f_frsize)
            .ok_or_else(|| Error::internal("filesystem reported a zero allocation block size"))?
            .get();
        let reserved = bytes
            .div_ceil(block)
            .checked_mul(block)
            .ok_or_else(|| Error::internal("artifact reservation overflow"))?;
        if !shared.fits_disk(disk.f_bavail.saturating_mul(block), reserved) {
            return Err(Error::new(
                Category::StorageFull,
                "insufficient unreserved disk capacity for artifact staging and cleanup headroom",
            ));
        }
        self.admission.uploads.claim(bytes, reserved)
    }

    pub fn reserved_cpus(&self, all: &[Instance], exclude: Option<InstanceId>) -> Result<u64> {
        let local = self.journal.node_id()?;
        let mut cpus = 0u64;
        for instance in all {
            if instance.worker.is_some_and(|node| node != local)
                || Some(instance.id) == exclude
                || instance.observed == ObservedState::Removed
            {
                continue;
            }

            if !self.holds_reservation(instance)? {
                continue;
            }

            cpus = cpus.saturating_add(u64::from(instance.spec.resources.vcpus));
        }
        Ok(cpus)
    }

    pub fn admit_cpus(
        &self,
        resources: &Resources,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> Result<()> {
        let cpus = self
            .reserved_cpus(all, exclude)?
            .saturating_add(u64::from(resources.vcpus));
        if cpus > thread::available_parallelism()?.get() as u64 {
            return Err(Error::from(PendingReason::CpuCapacity));
        }
        Ok(())
    }

    pub fn admit_gpus(
        &self,
        resources: &Resources,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> Result<()> {
        if resources.gpus == 0 {
            return Ok(());
        }

        let local = self.journal.node_id()?;
        let held: usize = all
            .iter()
            .filter(|instance| {
                instance.worker.is_none_or(|node| node == local)
                    && Some(instance.id) != exclude
                    && instance.observed != ObservedState::Removed
            })
            .map(|instance| usize::from(instance.spec.resources.gpus))
            .sum();
        if held + usize::from(resources.gpus) > self.drivers.gpus().len() {
            return Err(Error::from(PendingReason::GpuCapacity));
        }
        Ok(())
    }

    pub fn admit(&self, instance: &Instance, all: &[Instance]) -> Result<()> {
        self.admit_cpus(&instance.spec.resources, all, Some(instance.id))?;
        self.admit_gpus(&instance.spec.resources, all, Some(instance.id))?;
        let reserved = self.reservations(all, Some(instance.id))?;
        self.admit_resources(
            &instance.spec,
            reserved,
            if instance.previous_attempt.is_some() {
                0
            } else {
                u64::from(instance.spec.resources.writable_mib)
            },
        )
    }

    pub fn admit_management(
        &self,
        spec: &InstanceSpec,
        all: &[Instance],
        temporary_mib: u64,
    ) -> Result<()> {
        self.admit_resources(spec, self.reservations(all, None)?, temporary_mib)
    }

    pub fn instance_terminated(&self, instance: &Instance) -> Result<bool> {
        Ok(self.journal.get(instance.attempt)?.is_some_and(|record| {
            record.instance == instance.id
                && record.attempt == instance.attempt
                && record.cleanup != CleanupState::Pending
        }))
    }

    pub fn restart_ready(&self, instance: &Instance) -> Result<bool> {
        if !self.instance_terminated(instance)? {
            return Ok(false);
        }

        if instance.spec.runtime == Runtime::Docker {
            if !self.drivers.engine()?.exists(instance.id)?
                && !capsid_model::restart::unallocated_admission(instance)
            {
                return Err(Error::conflict(
                    "retained instance container is missing; refusing to create an empty replacement",
                ));
            }

            self.validate(&instance.spec)?;
            return Ok(true);
        }

        if instance.spec.runtime == Runtime::Host {
            if !self.root.instance(instance.id).host_root().try_exists()?
                && !capsid_model::restart::unallocated_admission(instance)
            {
                return Err(Error::conflict(
                    "retained instance root is missing; refusing to create an empty replacement",
                ));
            }

            self.validate(&instance.spec)?;
            return Ok(true);
        }

        let disk = self.root.instance(instance.id).private_disk();
        match fs::symlink_metadata(disk) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => {
                return Err(Error::conflict(
                    "retained instance disk is not a regular file",
                ));
            }
            Err(error)
                if error.kind() == io::ErrorKind::NotFound
                    && capsid_model::restart::unallocated_admission(instance) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(Error::conflict(
                    "retained instance writable disk is missing; refusing to create an empty replacement",
                ));
            }
            Err(error) => return Err(error.into()),
        }

        self.validate(&instance.spec)?;
        Ok(true)
    }

    pub fn admit_restart(&self, instance: &Instance, all: &[Instance]) -> Result<()> {
        admit_metadata(&self.root)?;
        fault::restart_capacity(&self.root, instance.attempt)?;
        self.admit_cpus(&instance.spec.resources, all, Some(instance.id))?;
        self.admit_resources(
            &instance.spec,
            self.reservations(all, Some(instance.id))?,
            if capsid_model::restart::unallocated_admission(instance) {
                u64::from(instance.spec.resources.writable_mib)
            } else {
                0
            },
        )
    }

    pub fn admit_resources(
        &self,
        spec: &InstanceSpec,
        reserved: Reservations,
        disk_mib: u64,
    ) -> Result<()> {
        self.admit_capacity(reserved_memory_mib(spec)?, reserved, disk_mib)
    }

    pub fn admit_volume(&self, disk_mib: u64, all: &[Instance]) -> Result<()> {
        self.admit_capacity(
            reservation::VOLUME_PROVISIONING_MEMORY_MIB,
            self.reservations(all, None)?,
            disk_mib,
        )
    }

    pub fn admit_capacity(&self, needed: u64, reserved: Reservations, disk_mib: u64) -> Result<()> {
        let auxiliary = self
            .auxiliary()
            .ok_or_else(|| Error::from(PendingReason::ReservationsUnavailable))?;
        let capsid_host::HostMemory {
            total_mib: total_memory,
            available_mib: available_memory,
        } = capsid_host::host_memory()?;
        let shared = reserved + auxiliary;
        let publications = Reservations {
            memory_mib: self.admission.publication_memory_mib,
            disk_bytes: 0,
        };
        if !(shared + publications).fits_memory(total_memory, needed)
            || !Reservations::default().fits_memory(available_memory, needed)
        {
            return Err(Error::from(PendingReason::MemoryCapacity));
        }

        let disk = rustix::fs::statvfs(&self.root)?;
        let available = disk.f_bavail.saturating_mul(disk.f_frsize);
        if !shared.fits_disk(available, mib(disk_mib)) {
            return Err(Error::from(PendingReason::DiskCapacity));
        }
        Ok(())
    }
}
