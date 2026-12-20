use std::fs;

use capsid_attempt::Snapshot;
use capsid_core::IgnoreNotFound;
use capsid_disk::{self as disk, Disk, DiskLease};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::AttemptDir;
use capsid_model::{
    AttemptId, Instance, ObservedState, Runtime,
    worker::{CleanupState, WorkerRecord},
};
use capsid_runtime::host;

use crate::Worker;

impl Worker {
    pub(crate) fn remove(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        snapshot: Option<&Snapshot>,
        journal: Option<WorkerRecord>,
    ) -> Result<()> {
        if self.live(snapshot)? {
            return self.stop(instance, directory);
        }

        let mut record = journal.unwrap_or_else(|| WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: self.boot.clone(),
            supervisor: snapshot.map(|s| s.supervisor.clone()),
            observed: instance.observed.clone(),
            cleanup: CleanupState::Pending,
        });
        // The last attempt of one that arrived asleep ended on the worker it left.
        if record.cleanup == CleanupState::Pending && !instance.arrived {
            self.confirm_stopped(instance, snapshot)?;
            self.finish_egress(instance)?;
        }

        let _disk = DiskLease::begin_removal(&self.root, Disk::Instance(instance.id))?;
        fault::point(&self.root, "worker_deleting", instance.attempt)?;
        for attempt in self.journal.list_execution_attempts(instance.id)? {
            self.remove_attempt(instance, attempt.id)?;
        }

        fault::point(&self.root, "worker_deleted_attempt", instance.attempt)?;
        if instance.spec.runtime == Runtime::Docker {
            self.drivers.engine()?.remove(instance.id)?;
        }

        let private = self.root.instance(instance.id);
        // What an instance or its image wrote may hold directories their owner
        // cannot write.
        host::remove_root(&private.host_root())?;
        host::remove_root(&private.host_root_staging())?;
        host::remove_root(&private.writable())?;
        if private.exists() {
            fs::remove_dir_all(private)?;
        }

        fs::remove_file(self.root.stored_instance(instance.id)).ignore_not_found()?;
        for parent in [
            self.root.attempts(),
            self.root.instances(),
            self.root.stored_instances(),
            self.root.firecracker_jails(),
        ] {
            if parent.exists() {
                capsid_host::sync_directory(parent)?;
            }
        }

        record.observed = ObservedState::Removed;
        record.cleanup = CleanupState::ResourcesRemoved;
        self.journal.put(&record)?;
        self.journal
            .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
        Ok(())
    }

    fn remove_attempt(&mut self, instance: &Instance, attempt: AttemptId) -> Result<()> {
        if attempt != instance.attempt {
            let previous = self.journal.get(attempt)?;
            if previous.is_none_or(|record| {
                record.instance != instance.id || record.cleanup == CleanupState::Pending
            }) {
                return Err(Error::internal(
                    "prior attempt cleanup has no termination proof",
                ));
            }
        }

        disk::collect_attempt(&self.root, attempt)?;
        let owned = self.root.attempt(attempt);
        if owned.try_exists()? {
            fs::remove_dir_all(owned)?;
        }

        let jail = self.root.jail(attempt);
        if jail.try_exists()? {
            fs::remove_dir_all(jail)?;
        }

        if attempt != instance.attempt {
            for parent in [self.root.attempts(), self.root.firecracker_jails()] {
                if parent.exists() {
                    capsid_host::sync_directory(parent)?;
                }
            }
            if let Some(mut previous) = self.journal.get(attempt)? {
                previous.cleanup = CleanupState::ResourcesRemoved;
                self.journal.put(&previous)?;
            }
        }
        Ok(())
    }
}
