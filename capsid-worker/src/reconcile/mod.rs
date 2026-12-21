mod claims;
mod removal;
mod stop;

use std::{
    ffi::OsStr,
    fs, thread,
    time::{Duration, Instant},
};

use capsid_attempt::{
    ProcessState, Snapshot,
    keys::{self, KeyRequest, Lookup, Sealed},
};
use capsid_checkpoint::transfer::{self as checkpoints, lazy};
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic};
use capsid_dataset as dataset;
use capsid_disk as disk;
use capsid_egress::grants::Scope;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::AttemptDir;
use capsid_model::{
    DesiredState, Instance, ObservedState, PendingReason, Runtime, StartupStage, Validate,
    fault::InstanceFault,
    logs::{LogStream, RetainedLog},
    time::UnixMillis,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::reason;
use capsid_runtime::host;

use crate::Worker;

const COLLECTION_INTERVAL: Duration = Duration::from_secs(60);

// The extension of an unpacked image that is being deleted.
const REMOVED: &str = "removed";

impl Worker {
    pub fn reconcile(&mut self) -> Result<()> {
        self.children.retain_mut(|child| match child.try_wait() {
            Ok(Some(_)) => false,
            Ok(None) => true,
            Err(error) => {
                diagnostic::error!("supervisor child {}: {}", child.id(), error.report());
                true
            }
        });
        self.journal.expire_leases(&capsid_host::boot_time()?)?;
        self.arm_claims()?;
        self.journal.release_gpus()?;
        self.journal.see_held(&self.boot, UnixMillis::now())?;
        let instances = self.journal.list_execution_instances()?;
        let node = self.journal.node_id()?;
        if let Some(gateway) = &self.workspace_gateway {
            gateway.update(&instances, node);
        }

        if let Some(gateway) = &self.guest_gateway {
            gateway.update(&instances, node);
        }

        self.bootstrap_retries.retain(|attempt, _| {
            instances
                .iter()
                .any(|instance| instance.attempt == *attempt)
        });
        if let Err(error) = self.collect_containers(&instances) {
            diagnostic::error!("docker container collection: {}", error.report());
        }

        if let Err(error) = self.collect_gvisor_images(&instances) {
            diagnostic::error!("gvisor image collection: {}", error.report());
        }

        self.sleeping_ports
            .poll(&self.root, &self.journal, &instances);
        for instance in &instances {
            if self.journal.management_busy(instance.id)?
                || self.journal.checkpoint_capture_pending(instance.id)?
            {
                continue;
            }
            if let Err(error) = self.reconcile_one(instance, &instances) {
                diagnostic::error!("worker instance {}: {}", instance.id, error.report());
            }
        }
        Ok(())
    }

    fn collect_containers(&mut self, instances: &[Instance]) -> Result<()> {
        let Some(docker) = &self.drivers.docker else {
            return Ok(());
        };
        let engine = &docker.engine;
        if self
            .containers_collected
            .is_some_and(|collected| collected.elapsed() < COLLECTION_INTERVAL)
        {
            return Ok(());
        }

        self.containers_collected = Some(Instant::now());
        for orphan in engine.instances(&self.root)? {
            if !instances.iter().any(|instance| instance.id == orphan) {
                engine.remove(orphan)?;
            }
        }
        Ok(engine.collect_images(&self.root)?)
    }

    // Removes unpacked images whose prepared image and instances are gone.
    fn collect_gvisor_images(&mut self, instances: &[Instance]) -> Result<()> {
        if self.drivers.gvisor.is_none()
            || self
                .images_collected
                .is_some_and(|collected| collected.elapsed() < COLLECTION_INTERVAL)
        {
            return Ok(());
        }

        // Only the first pass finds removals that an earlier daemon left.
        let resumed = self.images_collected.is_none();
        self.images_collected = Some(Instant::now());
        let mut unused = Vec::new();
        for path in capsid_host::sorted_entries(&self.root.gvisor_images())? {
            if path
                .extension()
                .is_some_and(|extension| extension == REMOVED)
            {
                if resumed {
                    unused.push(path);
                }

                continue;
            }

            let name = path.file_name().and_then(OsStr::to_str).unwrap_or_default();
            if path.extension().is_some()
                || self.root.images().join(name).try_exists()?
                || instances.iter().any(|instance| {
                    instance.observed != ObservedState::Removed && instance.spec.image.hex() == name
                })
            {
                continue;
            }

            // A supervisor takes this lock before it looks for the image, so it
            // finds the whole image or none.
            if let Some(_lock) = capsid_host::try_lock_file(&path.with_extension("lock"))? {
                let removed = path.with_extension(REMOVED);
                fs::rename(&path, &removed)?;
                unused.push(removed);
            }
        }

        if !unused.is_empty() {
            // A large image has hundreds of thousands of files.
            thread::spawn(move || {
                for path in unused {
                    if let Err(error) = host::remove_root(&path) {
                        diagnostic::error!("unpacked image removal: {}", error.report());
                    }
                }
            });
        }
        Ok(())
    }

    pub(crate) fn reconcile_one(&mut self, instance: &Instance, all: &[Instance]) -> Result<()> {
        let directory = self.root.attempt(instance.attempt);
        let snapshot = self.recovered_snapshot(instance, &directory)?;
        let mut journal = self.journal.get(instance.attempt)?;
        if journal
            .as_ref()
            .is_some_and(|record| record.cleanup == CleanupState::TerminationConfirmed)
        {
            self.finish_egress(instance)?;
        }

        if let Some(record) = &mut journal
            && record.host_boot_id != self.boot
            && self.fence_previous_boot(instance, record)?
        {
            return Ok(());
        }

        if instance.desired == DesiredState::Absent {
            return self.remove(instance, &directory, snapshot.as_ref(), journal);
        }

        if let Some(snapshot) = &snapshot
            && snapshot.host_boot_id == self.boot
        {
            self.adopt(instance, &directory, snapshot, journal.as_ref())?;
        }

        // An unknown application result does not prevent collecting execution
        // resources and fencing its grant once termination is actually proven.
        if !journal
            .as_ref()
            .is_some_and(|record| record.cleanup != CleanupState::Pending)
            && self.terminal(instance, snapshot.as_ref())?
        {
            self.confirm_stopped(instance, snapshot.as_ref())?;
            self.finish_egress(instance)?;
            journal = self.journal.get(instance.attempt)?;
        }

        let terminated = journal
            .as_ref()
            .is_some_and(|record| record.cleanup != CleanupState::Pending);
        if terminated && self.complete(instance, &directory)? {
            return Ok(());
        }

        if instance.desired == DesiredState::Stopped {
            return self.settle_stopped(instance, &directory, snapshot.as_ref(), terminated);
        }

        // The supervisor tells the guest of a stop that waits for its answer.
        if let Some(handover) = &instance.handover
            && snapshot.is_some()
            && !directory.handover().exists()
        {
            capsid_host::atomic_json(&directory.handover(), handover)?;
        }

        if snapshot.is_some() {
            write_fault(&directory, instance.fault.as_ref())?;
        }

        self.start(instance, all, &directory, snapshot.as_ref())
    }

    fn recovered_snapshot(
        &self,
        instance: &Instance,
        directory: &AttemptDir,
    ) -> Result<Option<Snapshot>> {
        let snapshot = match capsid_host::read_json_optional::<Snapshot>(&directory.status())? {
            Some(value)
                if value.attempt == instance.attempt
                    && value.schema_version == versions::STATE_RECORD =>
            {
                Some(value)
            }
            Some(_) => {
                return Err(Error::internal(
                    "supervisor snapshot identity does not match",
                ));
            }
            None => None,
        };
        Ok(
            if let Some(observed) = &snapshot
                && observed.host_boot_id == self.boot
                && !capsid_host::process_is_live(&observed.supervisor)?
            {
                let final_snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
                if final_snapshot.attempt != observed.attempt
                    || final_snapshot.supervisor != observed.supervisor
                    || final_snapshot.host_boot_id != observed.host_boot_id
                    || final_snapshot.schema_version != versions::STATE_RECORD
                {
                    return Err(Error::internal(
                        "supervisor snapshot changed owners during recovery",
                    ));
                }

                disk::recover_formatter(&self.root, instance.id, &final_snapshot)?;
                Some(final_snapshot)
            } else {
                snapshot
            },
        )
    }

    // Returns whether the instance needs no further reconciliation this pass.
    fn fence_previous_boot(
        &mut self,
        instance: &Instance,
        record: &mut WorkerRecord,
    ) -> Result<bool> {
        // Processes from a previous host boot cannot still execute. Keep
        // this proof even if their supervisor metadata was never published.
        self.journal.release_when_seen(record.attempt)?;
        record.cleanup = CleanupState::TerminationConfirmed;
        self.journal.put(record)?;
        let observation = ObservedState::Stopped { outcome: None };
        if instance.desired == DesiredState::Running {
            self.journal.observe_execution(
                instance.id,
                instance.attempt,
                ObservedState::Unknown {
                    reason: "host reboot interrupted execution; application outcome is unknown"
                        .to_owned(),
                },
            )?;
            return Ok(true);
        }

        self.journal
            .observe_execution(instance.id, instance.attempt, observation)?;
        Ok(false)
    }

    pub(crate) fn adopt(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        snapshot: &Snapshot,
        journal: Option<&WorkerRecord>,
    ) -> Result<()> {
        // A supervisor writes its final status before it exits. When it exited
        // after `snapshot` was read, such as a launch that failed at once, the
        // status it left is the outcome; reading the older one would report an
        // unknown result for a run that finished.
        let reread;
        let snapshot = if !matches!(snapshot.runtime, ProcessState::Exited { .. })
            && !capsid_host::process_is_live(&snapshot.supervisor)?
        {
            reread = self.recovered_snapshot(instance, directory)?;
            reread
                .as_ref()
                .filter(|current| current.host_boot_id == self.boot)
                .unwrap_or(snapshot)
        } else {
            snapshot
        };
        if !capsid_host::process_is_live(&snapshot.supervisor)?
            && matches!(snapshot.runtime, ProcessState::Running { .. })
        {
            // A dead supervisor cannot enforce guest/network lifetime.
            // Stop its owned VMM while keeping the application unknown.
            self.stop(instance, directory)?;
        }

        let owned_service = self.service_owns(instance, snapshot)?;
        if owned_service && self.live(Some(snapshot))? {
            fault::point(&self.root, "worker_adopting", instance.attempt)?;
        }

        let observed = if !matches!(snapshot.runtime, ProcessState::Exited { .. })
            && !matches!(
                snapshot.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
            && (!capsid_host::process_is_live(&snapshot.supervisor)? || !owned_service)
        {
            ObservedState::Unknown {
                reason: "supervisor or service ownership could not be established before confirming VMM termination"
                    .to_owned(),
            }
        } else {
            snapshot.observed.clone()
        };

        self.journal.put(&WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: self.boot.clone(),
            supervisor: Some(snapshot.supervisor.clone()),
            observed: observed.clone(),
            cleanup: journal.map_or(CleanupState::Pending, |record| record.cleanup),
        })?;
        self.journal
            .observe_execution(instance.id, instance.attempt, observed)?;
        Ok(())
    }

    fn terminal(&self, instance: &Instance, snapshot: Option<&Snapshot>) -> Result<bool> {
        let terminal = matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) || snapshot.is_some_and(|snapshot| {
            matches!(instance.observed, ObservedState::Unknown { .. })
                || matches!(
                    snapshot.observed,
                    ObservedState::Stopped { .. }
                        | ObservedState::Failed { .. }
                        | ObservedState::Unknown { .. }
                )
        });
        Ok(terminal && !self.live(snapshot)?)
    }

    // Returns whether the finished attempt and its logs are recorded.
    fn complete(&mut self, instance: &Instance, directory: &AttemptDir) -> Result<bool> {
        let current = self.journal.find_execution_instance(instance.id)?;
        if matches!(
            current.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            let read = |stream: LogStream| -> Result<RetainedLog> {
                let log: RetainedLog =
                    capsid_host::read_json_optional(&directory.log(stream))?.unwrap_or_default();
                log.validate()?;
                Ok(log)
            };
            let succeeded = matches!(
                &current.observed,
                ObservedState::Stopped { outcome: Some(outcome) } if outcome.succeeded()
            );
            dataset::settle(&self.root, instance.attempt, succeeded)?;
            let application = read(LogStream::Application)?;
            let serial = read(LogStream::Serial)?;
            self.journal.complete_execution(
                instance.id,
                instance.attempt,
                &application,
                &serial,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    fn settle_stopped(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        snapshot: Option<&Snapshot>,
        terminated: bool,
    ) -> Result<()> {
        if !terminated && directory.supervisor().exists() {
            self.stop(instance, directory)?;
        }

        if self.live(snapshot)? {
            return self.stop(instance, directory);
        }

        if !terminated && snapshot.is_none() && directory.launch_intent().exists() {
            self.retry_bootstrap(instance)?;
            return Ok(());
        }

        if !terminated {
            self.confirm_stopped(instance, snapshot)?;
            self.finish_egress(instance)?;
        }

        if !matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            self.journal.observe_execution(
                instance.id,
                instance.attempt,
                ObservedState::Stopped { outcome: None },
            )?;
        }
        Ok(())
    }

    fn start(
        &mut self,
        instance: &Instance,
        all: &[Instance],
        directory: &AttemptDir,
        snapshot: Option<&Snapshot>,
    ) -> Result<()> {
        if !matches!(instance.observed, ObservedState::Pending { .. }) {
            return Ok(());
        }

        // The delivery task fetches the image and the bundles.
        let manifest = self.root.image(&instance.spec.image).manifest();
        if fs::symlink_metadata(&manifest)
            .ignore_not_found()?
            .is_none()
        {
            return self.wait(instance, PendingReason::FetchingImage);
        }

        if instance
            .spec
            .bundles
            .iter()
            .any(|mount| !self.root.bundle(&mount.bundle).is_file())
        {
            return self.wait(instance, PendingReason::FetchingBundle);
        }

        if instance
            .spec
            .datasets
            .iter()
            .filter_map(dataset::Key::of)
            .any(|key| !dataset::holds(&self.root, &key))
        {
            return self.wait(instance, PendingReason::FetchingDataset);
        }

        // And a checkpoint that another worker captured, once it is here or
        // a lazy copy has what a restore starts with, and its key, which the
        // supervisor opens it with.
        let restore = self
            .journal
            .checkpoint_restore_source(instance.id, instance.attempt)?;
        if let Some(source) = &restore {
            if !checkpoints::present(&self.root, source.checkpoint)
                && !lazy::ready(&self.root, source.checkpoint)
            {
                return Ok(());
            }

            // A lookup hands a key out once, so one that waits for admission
            // keeps the key it was handed.
            let sealed = Sealed::Checkpoint(source.checkpoint);
            if !directory.launch_intent().exists()
                && !keys::is_handed_over(&self.root, instance.attempt, sealed)?
            {
                let request = KeyRequest {
                    instance: instance.id,
                    attempt: instance.attempt,
                    sealed,
                };
                match self.keys.lookup(request) {
                    Lookup::Ready(key) => {
                        keys::hand_over(&self.root, instance.attempt, sealed, &key)?;
                    }
                    Lookup::Waiting | Lookup::Refused(_) => {
                        return self.wait(instance, PendingReason::CheckpointKey);
                    }
                }
            }
        }

        if directory.launch_intent().exists() {
            if snapshot.is_none() {
                self.retry_bootstrap(instance)?;
            }
            return Ok(());
        }

        if fault::simulated(&self.root) {
            return match self.assign_gpus(instance) {
                Ok(_) => self.simulate(instance),
                Err(error) => self.admission_failed(instance, &error),
            };
        }

        // A booted VM opens its volumes with their keys; a restored one keeps
        // them open.
        if restore.is_none()
            && !self.hand_over_volume_keys(
                instance.id,
                instance.attempt,
                &instance.spec,
                instance.attempt,
            )?
        {
            return self.wait(instance, PendingReason::VolumeKey);
        }

        let filled: Vec<_> = restore
            .iter()
            .flat_map(|source| source.fills.iter().map(|fill| fill.volume))
            .collect();
        let gpus = match fault::admit(&self.root, instance.attempt)
            .and_then(|()| self.validate(&instance.spec, &filled))
            .and_then(|()| self.admit(instance, all))
            .and_then(|()| self.assign_gpus(instance))
        {
            Ok(gpus) => gpus,
            Err(error) => return self.admission_failed(instance, &error),
        };

        self.reserve_attempt(instance)?;
        fault::point(&self.root, "worker_reserved", instance.attempt)?;
        if let Err(error) = self.prepare_and_launch(instance, gpus) {
            return self.launch_failed(instance, directory, &error);
        }
        Ok(())
    }

    // Without a supervisor or files of its own, the attempt later stops and goes
    // like one that never launched.
    fn simulate(&mut self, instance: &Instance) -> Result<()> {
        self.reserve_attempt(instance)?;
        self.journal.observe_execution(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
            },
        )?;
        Ok(())
    }

    fn wait(&mut self, instance: &Instance, reason: PendingReason) -> Result<()> {
        let pending = ObservedState::Pending {
            stage: match instance.observed {
                ObservedState::Pending { stage, .. } => stage,
                _ => StartupStage::Admission,
            },
            reason: Some(reason),
        };
        if instance.observed != pending {
            self.journal
                .observe_execution(instance.id, instance.attempt, pending)?;
        }
        Ok(())
    }

    fn admission_failed(&mut self, instance: &Instance, error: &Error) -> Result<()> {
        if error.is_busy() {
            let reason = error.pending().unwrap_or(PendingReason::ResourceCapacity);
            return self.wait(instance, reason);
        }

        self.journal.observe_execution(
            instance.id,
            instance.attempt,
            ObservedState::Failed {
                category: error.typed_category(),
                stage: StartupStage::Admission,
                reason: reason::of(&error),
            },
        )?;
        Ok(())
    }

    fn launch_failed(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        error: &Error,
    ) -> Result<()> {
        if error.is_busy() && !directory.launch_intent().exists() {
            let pending = ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(
                    error
                        .pending()
                        .unwrap_or(PendingReason::PreparationUnavailable),
                ),
            };
            if instance.observed != pending {
                self.journal
                    .observe_execution(instance.id, instance.attempt, pending)?;
            }
            return Ok(());
        }

        // No launch is replayed after an uncertain external process-creation response.
        let observed = if directory.launch_intent().exists() {
            ObservedState::Unknown {
                reason: reason::truncate(&format!("launch did not complete: {}", error.report())),
            }
        } else {
            ObservedState::Failed {
                category: error.typed_category(),
                stage: StartupStage::Preparation,
                reason: reason::of(&error),
            }
        };
        self.journal
            .observe_execution(instance.id, instance.attempt, observed)?;
        Ok(())
    }

    pub fn live(&self, snapshot: Option<&Snapshot>) -> Result<bool> {
        let Some(snapshot) = snapshot else {
            return Ok(false);
        };
        Ok(snapshot.host_boot_id == self.boot
            && (snapshot.live(&self.boot)? || snapshot.runtime.is_live()?))
    }

    pub(crate) fn service_owns(&self, instance: &Instance, snapshot: &Snapshot) -> Result<bool> {
        let Some(units) = &self.drivers.systemd else {
            return Ok(true);
        };
        if matches!(snapshot.runtime, ProcessState::Exited { .. }) {
            return Ok(true);
        }

        let Some(unit) = units.show(instance.attempt)? else {
            return Ok(false);
        };
        let cgroup = units.control_group(instance.attempt);
        if unit.main_pid != Some(snapshot.supervisor.pid)
            || unit.control_group.as_ref() != Some(&cgroup)
            || !unit.is_running()
        {
            return Ok(false);
        }

        // Docker runs a container in a cgroup of its own, outside the unit.
        // The supervisor, which the unit does hold, ends the container.
        if instance.spec.runtime == Runtime::Docker {
            return Ok(true);
        }

        // A VMM that has exited cannot be outside the unit. A launch that fails
        // at once leaves the supervisor running in its unit for a moment after
        // its VMM exits, before it writes the final status.
        if let ProcessState::Running { process } = &snapshot.runtime
            && capsid_host::process_is_live(process)?
        {
            let Some(membership) =
                fs::read_to_string(format!("/proc/{}/cgroup", process.pid)).ignore_not_found()?
            else {
                return Ok(true);
            };
            if !membership.lines().any(|line| {
                line.strip_prefix("0::").is_some_and(|path| {
                    path == cgroup
                        || path
                            .strip_prefix(&cgroup)
                            .is_some_and(|suffix| suffix.starts_with('/'))
                })
            }) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn finish_egress(&self, instance: &Instance) -> Result<()> {
        if instance.spec.egress.policy().is_some() {
            let scope = Scope {
                cluster: None,
                node: self.journal.node_id()?,
                instance: instance.id,
                attempt: instance.attempt,
            };
            let proof = self
                .journal
                .get(instance.attempt)?
                .ok_or_else(|| Error::internal("network cleanup ownership proof missing"))?;
            self.egress()?.finish(scope, proof)?;
        }
        Ok(())
    }
}

// Keeps the attempt's fault file as the instance names it, for its supervisor.
fn write_fault(directory: &AttemptDir, fault: Option<&InstanceFault>) -> Result<()> {
    let path = directory.fault();
    match fault {
        Some(fault) => {
            if capsid_host::read_json_optional::<InstanceFault>(&path)?.as_ref() != Some(fault) {
                capsid_host::atomic_json(&path, fault)?;
            }
        }
        None => {
            fs::remove_file(&path).ignore_not_found()?;
        }
    }
    Ok(())
}
