use std::collections::BTreeMap;

use capsid_core::units::mib;
use capsid_disk::allocated_bytes;
use capsid_error::{Error, Result};
use capsid_host::MANIFEST;
use capsid_model::{
    Instance, InstanceId, InstanceSpec, ObservedState, PendingReason, Resources, Runtime,
    StartupStage,
    checkpoint::{Manifest, RestoreSource},
    time::UnixMillis,
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::reservation::{
    EGRESS_AUTHORITY_MEMORY_MIB, Reservations, VOLUME_PROVISIONING_MEMORY_MIB,
};

use crate::{
    Worker,
    admission::reserved_memory,
    budget::Share,
    grants::{Claim, Grant},
    retention::admit_metadata,
};

impl Worker {
    pub fn reserve_management(&mut self, reservations: Option<Reservations>) {
        self.admission.management = reservations;
    }

    pub fn reserve_volumes(&mut self, reservations: Option<Reservations>) {
        self.admission.volumes = reservations;
    }

    // What the worker holds besides the instances that hold `instances`.
    fn held(&self, instances: Reservations) -> Option<Reservations> {
        Some(
            self.admission.management?
                + self.admission.volumes?
                + instances
                + Reservations {
                    memory_mib: if self.egress.is_some() {
                        EGRESS_AUTHORITY_MEMORY_MIB
                    } else {
                        0
                    },
                    ..Reservations::default()
                },
        )
    }

    fn holding(&self, instances: Reservations) -> Result<Reservations> {
        self.held(instances)
            .ok_or_else(|| Error::from(PendingReason::ReservationsUnavailable))
    }

    // Counts the worker's current reservations in the host's budget.
    pub fn publish_reservations(&self) -> Result<()> {
        let instances = self
            .journal
            .list_execution_instances()
            .map_err(Error::from)
            .and_then(|instances| {
                self.track_grants(&instances)?;
                self.reservations(&instances, None)
            });
        let held = instances
            .as_ref()
            .ok()
            .and_then(|instances| self.held(*instances));
        self.budget.set(Share::Worker, held);
        instances.map(|_| ())
    }

    // The attempts whose memory beyond what they reserve comes and goes.
    fn track_grants(&self, instances: &[Instance]) -> Result<()> {
        let Some(units) = &self.drivers.systemd else {
            return Ok(());
        };
        if !self.budget.overcommits() {
            return Ok(());
        }

        let mut bursting = BTreeMap::new();
        for instance in self.reserving(instances, None)? {
            let claim = Claim::of(&instance.spec)?;
            if claim.needed.burst_mib > 0 {
                bursting.insert(instance.attempt, claim);
            }
        }
        self.budget.track_grants(&bursting, |attempt, claim| {
            Grant::found(units, attempt, claim)
        })
    }

    pub(crate) fn holds_reservation(&self, instance: &Instance) -> Result<bool> {
        if let Some(record) = self.journal.get_attempt(instance.attempt)? {
            if record.instance != instance.id {
                return Err(Error::corrupt(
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

    pub(crate) fn reserve_attempt(&mut self, instance: &Instance) -> Result<()> {
        if let Some(record) = self.journal.get_attempt(instance.attempt)? {
            if record.instance != instance.id || record.cleanup != CleanupState::Pending {
                return Err(Error::internal(
                    "terminated or foreign attempt cannot acquire resources",
                ));
            }
            return Ok(());
        }
        self.journal
            .put_attempt(
                &WorkerRecord {
                    instance: instance.id,
                    attempt: instance.attempt,
                    host_boot_id: self.boot,
                    supervisor: None,
                    observed: ObservedState::Pending {
                        stage: StartupStage::Preparation,
                        reason: None,
                    },
                    cleanup: CleanupState::Pending,
                },
                UnixMillis::now(),
            )
            .map_err(Error::from)
    }

    // The instances whose resources are held, but for `exclude`.
    fn reserving<'a>(
        &self,
        instances: &'a [Instance],
        exclude: Option<InstanceId>,
    ) -> Result<Vec<&'a Instance>> {
        let mut reserving = Vec::new();
        for instance in instances {
            if Some(instance.id) != exclude
                && instance.observed != ObservedState::Removed
                && self.holds_reservation(instance)?
            {
                reserving.push(instance);
            }
        }
        Ok(reserving)
    }

    pub fn reservations(
        &self,
        instances: &[Instance],
        exclude: Option<InstanceId>,
    ) -> Result<Reservations> {
        let mut resources = Reservations::default();
        for instance in self.reserving(instances, exclude)? {
            let path = self.root.instance(instance.id).private_disk();
            let allocated = allocated_bytes(&[path])?;
            resources += Reservations {
                disk_bytes: mib(u64::from(instance.spec.resources.writable_mib))
                    .saturating_sub(allocated),
                ..reserved_memory(&instance.spec)?
            };
        }
        Ok(resources)
    }

    pub(crate) fn reserved_cpus(
        &self,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> Result<u64> {
        let mut cpus = 0u64;
        for instance in self.reserving(all, exclude)? {
            cpus = cpus.saturating_add(u64::from(instance.spec.resources.vcpus));
        }
        Ok(cpus)
    }

    pub(crate) fn admit_cpus(
        &self,
        resources: &Resources,
        all: &[Instance],
        exclude: Option<InstanceId>,
    ) -> Result<()> {
        let cpus = self
            .reserved_cpus(all, exclude)?
            .saturating_add(u64::from(resources.vcpus));
        if cpus > self.vcpus()? {
            return Err(Error::from(PendingReason::CpuCapacity));
        }
        Ok(())
    }

    // `restore` is the checkpoint that the instance starts from.
    pub fn admit(
        &self,
        instance: &Instance,
        all: &[Instance],
        restore: Option<&RestoreSource>,
    ) -> Result<()> {
        admit_metadata(&self.root.worker_db())?;
        self.admit_cpus(&instance.spec.resources, all, Some(instance.id))?;
        let reserved = self.reservations(all, Some(instance.id))?;
        let disk_mib = if self.root.stored_instance(instance.id).try_exists()? {
            0
        } else {
            u64::from(instance.spec.resources.writable_mib)
        };
        let filled = match restore {
            Some(source) if self.budget.overcommits() => self.filled_mib(instance, source)?,
            _ => 0,
        };
        let mut claim = Claim::of(&instance.spec)?;
        claim.needed.disk_bytes = mib(disk_mib);
        self.budget
            .admit_attempt(instance.attempt, self.holding(reserved)?, claim, filled)
    }

    // What the guest needs at once beyond the memory that it reserves. The fork of
    // a VM shares its checkpoint's, so it takes memory only as it writes.
    fn filled_mib(&self, instance: &Instance, restore: &RestoreSource) -> Result<u64> {
        let resources = &instance.spec.resources;
        let shared = restore.fork && instance.spec.runtime == Runtime::Firecracker;
        if shared || resources.memory_reserve_mib.is_none() {
            return Ok(0);
        }

        let manifest: Option<Manifest> = capsid_host::read_json_optional(
            &self.root.checkpoint(restore.checkpoint).join(MANIFEST),
        )?;
        let used = manifest
            .and_then(|manifest| manifest.sealed)
            .map_or(0, |sealed| sealed.used_memory_bytes);
        Ok(resources.filled_memory_mib(used))
    }

    pub(crate) fn admit_management(
        &self,
        spec: &InstanceSpec,
        all: &[Instance],
        temporary_mib: u64,
    ) -> Result<()> {
        self.admit_resources(spec, self.reservations(all, None)?, temporary_mib)
    }

    pub(crate) fn instance_terminated(&self, instance: &Instance) -> Result<bool> {
        Ok(self
            .journal
            .get_attempt(instance.attempt)?
            .is_some_and(|record| {
                record.instance == instance.id && record.cleanup != CleanupState::Pending
            }))
    }

    pub(crate) fn admit_resources(
        &self,
        spec: &InstanceSpec,
        reserved: Reservations,
        disk_mib: u64,
    ) -> Result<()> {
        self.admit_capacity(reserved_memory(spec)?, reserved, disk_mib)
    }

    pub fn admit_volume(&self, disk_mib: u64, all: &[Instance]) -> Result<()> {
        self.admit_capacity(
            Reservations {
                memory_mib: VOLUME_PROVISIONING_MEMORY_MIB,
                ..Reservations::default()
            },
            self.reservations(all, None)?,
            disk_mib,
        )
    }

    pub(crate) fn admit_capacity(
        &self,
        memory: Reservations,
        reserved: Reservations,
        disk_mib: u64,
    ) -> Result<()> {
        self.budget.admit(
            Share::Worker,
            self.holding(reserved)?,
            Reservations {
                disk_bytes: mib(disk_mib),
                ..memory
            },
        )
    }
}
