use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_checkpoint::restore;
use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_host::AttemptDir;
use capsid_model::{
    Instance, Runtime,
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
            && self.journal.get(instance.attempt)?.is_some_and(|record| {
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
            Some(manager) => {
                if !manager.is_inactive(instance.attempt)? {
                    return Err(Error::internal(
                        "systemd has not confirmed the VM service stopped",
                    ));
                }
                if manager.cgroup_directory(instance.attempt).exists() {
                    return Err(Error::internal("VM cgroup cleanup remains pending"));
                }
            }
            // Without a unit, only the supervisor knew whether the runtime it
            // started is still running.
            None if snapshot
                .is_none_or(|s| s.host_boot_id == self.boot && s.creation_uncertain())
                && self.root.attempt(instance.attempt).launch_intent().exists() =>
            {
                return Err(Error::internal(
                    "runtime creation has no authoritative result; termination remains uncertain",
                ));
            }
            None => {}
        }

        network::cleanup(&self.root.attempt(instance.attempt), instance.attempt)?;
        let config_path = self.root.attempt(instance.attempt).supervisor();
        match capsid_host::read_json_optional::<SupervisorConfig>(&config_path)? {
            Some(config)
                if config.instance == instance.id && config.attempt == instance.attempt =>
            {
                restore::release_inputs(&self.root, &config)?;
            }
            Some(_) => {
                return Err(Error::internal(
                    "checkpoint cleanup changed its attempt owner",
                ));
            }
            None => {}
        }

        let mut record = self
            .journal
            .get(instance.attempt)?
            .unwrap_or_else(|| WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: self.boot.clone(),
                supervisor: snapshot.map(|snapshot| snapshot.supervisor.clone()),
                observed: instance.observed.clone(),
                cleanup: CleanupState::Pending,
            });
        record.cleanup = CleanupState::TerminationConfirmed;
        self.journal.put(&record)?;
        Ok(())
    }

    pub(crate) fn stop(&self, instance: &Instance, directory: &AttemptDir) -> Result<()> {
        if !directory.stop().exists() {
            // Whoever held the lease knew when it would end.
            let grace_ms = if self.journal.lease_expired(instance.id)? {
                0
            } else {
                instance.spec.process.stop_grace_ms
            };
            capsid_host::atomic_json(
                &directory.stop(),
                &StopIntent {
                    requested_at: UnixMillis::now(),
                    grace_ms,
                },
            )?;
        }

        // A host-runtime attempt's processes die with its supervisor.
        if instance.spec.runtime == Runtime::Host {
            return Ok(());
        }

        if instance.spec.runtime == Runtime::Docker {
            if let Ok(snapshot) = capsid_host::read_json::<Snapshot>(&directory.status())
                && !capsid_host::process_is_live(&snapshot.supervisor)?
                && matches!(snapshot.runtime, ProcessState::Running { .. })
            {
                self.drivers.engine()?.kill(instance.id)?;
            }
            return Ok(());
        }

        if let Some(manager) = &self.drivers.systemd {
            // The service supervisor handles the normal deadline. systemd remains
            // the authority if a supervisor was killed and only its VMM survived.
            let snapshot = capsid_host::read_json_optional::<Snapshot>(&directory.status())?;
            if let Some(snapshot) = snapshot
                && !capsid_host::process_is_live(&snapshot.supervisor)?
            {
                manager.stop(instance.attempt)?;
            }
        } else if let Ok(snapshot) = capsid_host::read_json::<Snapshot>(&directory.status())
            && snapshot.host_boot_id == self.boot
            && !capsid_host::process_is_live(&snapshot.supervisor)?
            && let ProcessState::Running { process } = &snapshot.runtime
        {
            capsid_host::terminate_process(process)?;
        }
        Ok(())
    }
}
