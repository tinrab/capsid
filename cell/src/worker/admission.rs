//! Host capacity admission and reservation ownership for every start path.

use super::Worker;
use crate::{
    admission::{self, Reservations, UploadAllocation},
    cluster::{self, egress::MEMORY_MIB},
    domain::{
        self, CleanupState, Instance, InstanceId, InstanceSpec, Isolation, ObservedState,
        PendingReason, ResourceLimits, Runtime, StartupStage, WorkerRecord,
    },
    egress::{EgressPolicy, protection},
    fault,
    pull::ACQUISITION_RESERVATION,
    restart, retention,
    runtime::docker,
};
use rustix::fs::MetadataExt;
use std::{fs, io, net::IpAddr, num::NonZeroU64, thread};

impl Worker {
    /// Account for builder and management VMs before application admission.
    pub(crate) fn reserve_auxiliary(&mut self, resources: Option<Reservations>) {
        self.reserved_auxiliary = resources;
    }

    pub(crate) fn auxiliary(&self) -> Option<Reservations> {
        Some(
            self.reserved_auxiliary?
                + self.reserved_volumes?
                + Reservations {
                    memory_mib: self
                        .peer_network
                        .map_or(0, |reservation| reservation.memory_mib)
                        + if self.egress_authority { MEMORY_MIB } else { 0 },
                    disk_bytes: 0,
                },
        )
    }

    /// Retain the peer runtime's admission promise for this worker's lifetime.
    pub(crate) fn reserve_peer_network(
        &mut self,
        reservation: Option<cell_p2p::MemoryReservation>,
    ) -> io::Result<()> {
        if let Some(reservation) = reservation {
            let (total, available) = admission::host_memory()?;
            if !reservation.validate(total) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid peer networking memory reservation",
                ));
            }
            let extra = reservation
                .memory_mib
                .saturating_sub(self.peer_network.map_or(0, |old| old.memory_mib));
            if !Reservations::default().fits_memory(available, extra) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "insufficient host memory for peer networking",
                ));
            }
        }
        self.peer_network = reservation;
        Ok(())
    }

    /// Configure networking on the same actor that admits local work.
    pub(crate) fn configure_peer_profile(
        &mut self,
        config: &cell_p2p::Config,
        all: &[Instance],
    ) -> io::Result<()> {
        let config = cluster::normalize_peer_profile(config)?;
        let extra_protection = config.ip_addresses().into_iter().filter_map(|ip| match ip {
            IpAddr::V4(ip) => Some(ip),
            _ => None,
        });
        protection::publish(
            &self.root,
            extra_protection,
            Some(self.network.dns_upstream),
        )?;
        let reservation = config.memory_reservation().map_err(io::Error::other)?;
        let previous = self.peer_network;
        let extra = reservation
            .memory_mib
            .saturating_sub(previous.map_or(0, |old| old.memory_mib));
        self.admit_capacity(extra, self.reservations(all, None)?, 0)
            .map_err(|error| io::Error::new(io::ErrorKind::WouldBlock, error))?;
        self.reserve_peer_network(Some(reservation))?;
        if let Err(error) = cluster::install_peer_profile(&self.root, &config) {
            self.peer_network = previous;
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn reserve_acquisitions(&mut self, resources: Reservations) {
        self.reserved_acquisitions = resources;
    }

    /// What a registry acquisition waits for, or `None` when it fits now.
    pub(crate) fn acquisition_wait(&self, all: &[Instance]) -> io::Result<Option<PendingReason>> {
        let Some(auxiliary) = self.auxiliary() else {
            return Ok(Some(PendingReason::ReservationsUnavailable));
        };
        let shared = self.reservations(all, None)?
            + auxiliary
            + Reservations {
                memory_mib: self.reserved_publication_memory_mib,
                disk_bytes: 0,
            };
        let needed = ACQUISITION_RESERVATION;
        let (total, available) = admission::host_memory()?;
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

    pub(crate) fn reserve_publications(&mut self, memory_mib: u64) {
        self.reserved_publication_memory_mib = memory_mib;
    }

    pub(crate) fn admit_replacement(
        &self,
        resources: &ResourceLimits,
        egress: EgressPolicy,
        private_network: bool,
        runtime: Runtime,
        isolation: Isolation,
        all: &[Instance],
    ) -> io::Result<()> {
        retention::admit_metadata(&self.root)?;
        self.admit_cpus(resources, all, None)?;
        self.admit_gpus(resources, all, None)?;
        self.admit_capacity(
            domain::reserved_memory_mib(resources, egress, private_network, runtime, isolation)?,
            self.reservations(all, None)?,
            u64::from(resources.writable_mib),
        )
        .map_err(|error| io::Error::new(io::ErrorKind::WouldBlock, error))
    }

    pub(crate) fn admit_publication(
        &self,
        all: &[Instance],
        additional_mib: u64,
    ) -> io::Result<()> {
        self.admit_capacity(
            crate::publication::RESERVATION_MIB + additional_mib,
            self.reservations(all, None)?,
            0,
        )
    }

    /// A journal reservation precedes preparation and every external launch.
    /// Unadmitted intent owns no compute; missing recovery proof stays reserved.
    pub(super) fn holds_reservation(&self, instance: &Instance) -> io::Result<bool> {
        if let Some(record) = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
        {
            if record.instance != instance.id || record.attempt != instance.attempt {
                return Err(io::Error::other(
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
            return self
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("launch.intent")
                .try_exists();
        }
        Ok(true)
    }

    /// Commit the capacity claim before preparation, serialized by the worker actor.
    pub(crate) fn reserve_attempt(&mut self, instance: &Instance) -> io::Result<()> {
        if let Some(record) = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
        {
            if record.instance != instance.id
                || record.attempt != instance.attempt
                || record.cleanup != CleanupState::Pending
            {
                return Err(io::Error::other(
                    "terminated or foreign attempt cannot acquire resources",
                ));
            }
            return Ok(());
        }
        self.journal
            .save(&WorkerRecord {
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
            .map_err(io::Error::other)
    }

    /// Held application promises used by every admission path. Existing backing
    /// files already consume free disk; queued intent does not reserve resources.
    pub(crate) fn reservations(
        &self,
        instances: &[Instance],
        exclude: Option<InstanceId>,
    ) -> io::Result<Reservations> {
        let mut resources = self.uploads.reservations() + self.reserved_acquisitions;
        let local = self.journal.node_id().map_err(io::Error::other)?;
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
            let path = self
                .root
                .join("instances")
                .join(instance.id.to_string())
                .join("private.ext4");
            let allocated = match fs::symlink_metadata(path) {
                Ok(metadata) if metadata.is_file() => metadata.blocks().saturating_mul(512),
                Ok(_) => {
                    return Err(io::Error::other(
                        "instance writable backing is not a regular file",
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
                Err(error) => return Err(error),
            };
            resources += Reservations {
                memory_mib: instance.spec.reserved_memory_mib()?,
                disk_bytes: (u64::from(instance.spec.resources.writable_mib) * 1024 * 1024)
                    .saturating_sub(allocated),
            };
        }
        Ok(resources)
    }

    /// Serialized with application and helper admission by the control actor.
    pub(crate) fn reserve_upload(
        &mut self,
        bytes: u64,
        all: &[Instance],
    ) -> io::Result<UploadAllocation> {
        let auxiliary = self.auxiliary().ok_or_else(|| io::Error::new(
            io::ErrorKind::WouldBlock, "shared resource reservations are unavailable; retry after node state can be inspected"))?;
        let shared = self.reservations(all, None)? + auxiliary;
        let disk = rustix::fs::statvfs(&self.root)?;
        let block = NonZeroU64::new(disk.f_frsize)
            .ok_or_else(|| io::Error::other("filesystem reported a zero allocation block size"))?
            .get();
        let reserved = bytes
            .div_ceil(block)
            .checked_mul(block)
            .ok_or_else(|| io::Error::other("artifact reservation overflow"))?;
        if !shared.fits_disk(disk.f_bavail.saturating_mul(block), reserved) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "insufficient unreserved disk capacity for artifact staging and cleanup headroom",
            ));
        }
        self.uploads.claim(bytes, reserved)
    }

    pub(super) fn reserved_cpus(
        &self,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> io::Result<u64> {
        let local = self.journal.node_id().map_err(io::Error::other)?;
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

    pub(super) fn admit_cpus(
        &self,
        resources: &ResourceLimits,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> io::Result<()> {
        let cpus = self
            .reserved_cpus(all, exclude)?
            .saturating_add(u64::from(resources.vcpus));
        if cpus > thread::available_parallelism()?.get() as u64 {
            return Err(PendingReason::CpuCapacity.into_io());
        }
        Ok(())
    }

    /// GPUs stay with an instance until it is removed, as its container's
    /// devices do, so every retained local instance holds its GPUs.
    pub(super) fn admit_gpus(
        &self,
        resources: &ResourceLimits,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> io::Result<()> {
        if resources.gpus == 0 {
            return Ok(());
        }
        let local = self.journal.node_id().map_err(io::Error::other)?;
        let held: usize = all
            .iter()
            .filter(|instance| {
                instance.worker.is_none_or(|node| node == local)
                    && Some(instance.id) != exclude
                    && instance.observed != ObservedState::Removed
            })
            .map(|instance| usize::from(instance.spec.resources.gpus))
            .sum();
        if held + usize::from(resources.gpus) > self.paths.gpus().len() {
            return Err(PendingReason::GpuCapacity.into_io());
        }
        Ok(())
    }

    pub(super) fn admit(&self, instance: &Instance, all: &[Instance]) -> io::Result<()> {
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

    pub(crate) fn admit_management(
        &self,
        spec: &InstanceSpec,
        all: &[Instance],
        temporary_mib: u64,
    ) -> io::Result<()> {
        self.admit_resources(spec, self.reservations(all, None)?, temporary_mib)
    }

    pub(crate) fn instance_terminated(&self, instance: &Instance) -> io::Result<bool> {
        Ok(self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
            .is_some_and(|record| {
                record.instance == instance.id
                    && record.attempt == instance.attempt
                    && record.cleanup != CleanupState::Pending
            }))
    }

    /// Shared preconditions for explicit and policy-driven retained-instance starts.
    pub(crate) fn restart_ready(&self, instance: &Instance) -> io::Result<bool> {
        if !self.instance_terminated(instance)? {
            return Ok(false);
        }
        if instance.spec.runtime == Runtime::Docker {
            if !docker::exists(&self.paths.docker()?.socket, instance.id)?
                && !restart::unallocated_admission(instance)
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "retained instance container is missing; refusing to create an empty replacement",
                ));
            }
            self.validate(&instance.spec)?;
            return Ok(true);
        }
        let disk = self
            .root
            .join("instances")
            .join(instance.id.to_string())
            .join("private.ext4");
        match fs::symlink_metadata(disk) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "retained instance disk is not a regular file",
                ));
            }
            Err(error)
                if error.kind() == io::ErrorKind::NotFound
                    && restart::unallocated_admission(instance) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "retained instance writable disk is missing; refusing to create an empty replacement",
                ));
            }
            Err(error) => return Err(error),
        }
        self.validate(&instance.spec)?;
        Ok(true)
    }

    /// Keep capacity pressure from creating a stream of failed restart attempts.
    pub(crate) fn admit_restart(&self, instance: &Instance, all: &[Instance]) -> io::Result<()> {
        retention::admit_metadata(&self.root)?;
        fault::restart_capacity(&self.root, instance.attempt)?;
        self.admit_cpus(&instance.spec.resources, all, Some(instance.id))?;
        self.admit_resources(
            &instance.spec,
            self.reservations(all, Some(instance.id))?,
            if restart::unallocated_admission(instance) {
                u64::from(instance.spec.resources.writable_mib)
            } else {
                0
            },
        )
    }

    pub(super) fn admit_resources(
        &self,
        spec: &InstanceSpec,
        reserved: Reservations,
        disk_mib: u64,
    ) -> io::Result<()> {
        self.admit_capacity(spec.reserved_memory_mib()?, reserved, disk_mib)
    }

    pub(crate) fn admit_volume(&self, disk_mib: u64, all: &[Instance]) -> io::Result<()> {
        self.admit_capacity(
            crate::volume_jobs::RESERVATION_MIB,
            self.reservations(all, None)?,
            disk_mib,
        )
    }

    pub(super) fn admit_capacity(
        &self,
        needed: u64,
        reserved: Reservations,
        disk_mib: u64,
    ) -> io::Result<()> {
        let auxiliary = self
            .auxiliary()
            .ok_or_else(|| PendingReason::ReservationsUnavailable.into_io())?;
        let (total_memory, available_memory) = admission::host_memory()?;
        let shared = reserved + auxiliary;
        let publications = Reservations {
            memory_mib: self.reserved_publication_memory_mib,
            disk_bytes: 0,
        };
        if !(shared + publications).fits_memory(total_memory, needed)
            || !Reservations::default().fits_memory(available_memory, needed)
        {
            return Err(PendingReason::MemoryCapacity.into_io());
        }
        let disk = rustix::fs::statvfs(&self.root)?;
        let available = disk.f_bavail.saturating_mul(disk.f_frsize);
        if !shared.fits_disk(available, disk_mib.saturating_mul(1024 * 1024)) {
            return Err(PendingReason::DiskCapacity.into_io());
        }
        Ok(())
    }
}
