use std::{fs, thread};

use capsid_core::{IgnoreNotFound, len_u64, units::mib};
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, InstanceId, InstanceSpec, ObservedState, PendingReason, Resources, StartupStage,
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::reservation::{self, EGRESS_AUTHORITY_MEMORY_MIB, Reservations};
use rustix::fs::MetadataExt;

use crate::{Worker, admission::reserved_memory_mib, budget::Share, retention::admit_metadata};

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
                    disk_bytes: 0,
                },
        )
    }

    // Counts the worker's current reservations in the host's budget.
    pub fn publish_reservations(&self) -> Result<()> {
        let instances = self
            .journal
            .list_execution_instances()
            .map_err(Error::from)
            .and_then(|instances| self.reservations(&instances, None));
        let held = instances
            .as_ref()
            .ok()
            .and_then(|instances| self.held(*instances));
        self.budget.set(Share::Worker, held);
        instances.map(|_| ())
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
        let mut resources = Reservations::default();
        for instance in instances {
            if Some(instance.id) == exclude || matches!(instance.observed, ObservedState::Removed) {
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

    pub fn reserved_cpus(&self, all: &[Instance], exclude: Option<InstanceId>) -> Result<u64> {
        let mut cpus = 0u64;
        for instance in all {
            if Some(instance.id) == exclude || instance.observed == ObservedState::Removed {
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
        if cpus > len_u64(thread::available_parallelism()?.get()) {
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

        let held: usize = all
            .iter()
            .filter(|instance| {
                Some(instance.id) != exclude && instance.observed != ObservedState::Removed
            })
            .map(|instance| usize::from(instance.spec.resources.gpus))
            .sum();
        if held + usize::from(resources.gpus) > self.drivers.gpus().len() {
            return Err(Error::from(PendingReason::GpuCapacity));
        }
        Ok(())
    }

    pub fn admit(&self, instance: &Instance, all: &[Instance]) -> Result<()> {
        admit_metadata(&self.root.worker_db())?;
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
        let held = self
            .held(reserved)
            .ok_or_else(|| Error::from(PendingReason::ReservationsUnavailable))?;
        self.budget.admit(
            Share::Worker,
            held,
            Reservations {
                memory_mib: needed,
                disk_bytes: mib(disk_mib),
            },
        )
    }
}
