use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_checkpoint::restore;
use capsid_core::IgnoreNotFound;
use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_host::AttemptDir;
use capsid_model::{
    Instance, Runtime, StopsFor,
    time::UnixMillis,
    worker::{CleanupState, WorkerRecord},
};
use capsid_network as network;

use crate::Worker;

impl Worker {
    pub(crate) fn confirm_stopped(
        &mut self,
        instance: &Instance,
        snapshot: Option<&Snapshot>,
    ) -> Result<()> {
        if snapshot.is_none()
            && self
                .journal
                .get_attempt(instance.attempt)?
                .is_some_and(|record| {
                    record.cleanup == CleanupState::Pending && record.supervisor.is_some()
                })
        {
            return Err(Error::internal(
                "supervisor metadata missing; recorded execution termination remains unconfirmed",
            ));
        }

        if self.live(snapshot)? {
            return Err(Error::internal("execution is still live"));
        }

        if let Some(snapshot) = snapshot
            && !disk::preparation_terminated(&self.root, instance.id, snapshot)?
        {
            return Err(Error::internal(
                "application disk writer termination remains unconfirmed",
            ));
        }

        match &self.drivers.systemd {
            Some(units) => {
                if !units.is_inactive(instance.attempt)? {
                    return Err(Error::internal(
                        "systemd has not confirmed the VM service stopped",
                    ));
                }

                if units.cgroup_directory(instance.attempt).try_exists()? {
                    return Err(Error::internal("VM cgroup cleanup remains pending"));
                }
            }
            // Without a unit, only the supervisor knew whether the runtime it
            // started is still running.
            None if snapshot
                .is_none_or(|s| s.supervisor.boot == self.boot && s.creation_uncertain())
                && self
                    .root
                    .attempt(instance.attempt)
                    .launch_intent()
                    .try_exists()? =>
            {
                return Err(Error::internal(
                    "runtime creation has no authoritative result; termination remains uncertain",
                ));
            }
            None => {}
        }

        network::cleanup(&self.root, instance.attempt)?;
        if let Some(config) =
            SupervisorConfig::load(&self.root, instance.attempt).ignore_not_found()?
        {
            if config.instance != instance.id {
                return Err(Error::corrupt(
                    "the attempt's configuration names another instance",
                ));
            }

            restore::release_inputs(&self.root, &config)?;
        }

        let mut record = self
            .journal
            .get_attempt(instance.attempt)?
            .unwrap_or_else(|| WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: self.boot,
                supervisor: snapshot.map(|snapshot| snapshot.supervisor.process.clone()),
                observed: instance.observed.clone(),
                cleanup: CleanupState::Pending,
            });
        record.cleanup = CleanupState::TerminationConfirmed;
        self.journal.put_attempt(&record, UnixMillis::now())?;
        Ok(())
    }

    pub(crate) fn stop(&self, instance: &Instance, directory: &AttemptDir) -> Result<()> {
        if !directory.stop().try_exists()? {
            // Whoever held the lease knew when it would end, and a restore gives
            // up what the program would save.
            let rolls_back = instance.stops_for == Some(StopsFor::Restore);
            let grace_ms = if rolls_back || self.journal.lease_expired(instance.id)? {
                0
            } else {
                instance.spec.process.stop_grace_ms
            };
            capsid_host::atomic_json(
                &directory.stop(),
                &StopIntent {
                    requested_at: UnixMillis::now(),
                    grace_ms,
                    by_host: false,
                },
            )?;
        }

        // A host-runtime attempt's processes die with its supervisor.
        if instance.spec.runtime == Runtime::Host {
            return Ok(());
        }

        let Some(snapshot) = Snapshot::load(&self.root, instance.attempt)? else {
            return Ok(());
        };
        if snapshot.supervisor.is_live(&self.boot)? {
            return Ok(());
        }

        if instance.spec.runtime == Runtime::Docker {
            if matches!(snapshot.runtime, ProcessState::Running { .. }) {
                self.drivers.engine()?.kill(instance.id)?;
            }
        } else if let Some(units) = &self.drivers.systemd {
            // The service supervisor handles the normal deadline. systemd remains
            // the authority if a supervisor was killed and only its VMM survived.
            units.stop(instance.attempt)?;
        } else if snapshot.supervisor.boot == self.boot
            && let ProcessState::Running { process } = &snapshot.runtime
        {
            capsid_host::terminate_process(process)?;
        }
        Ok(())
    }
}
