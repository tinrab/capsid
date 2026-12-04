use std::{
    fs,
    time::{Duration, Instant},
};

use capsid_egress::grants::Scope;
use capsid_host::{AttemptDir, IgnoreNotFound, StateLayout, diagnostic, systemd};
use capsid_model::{
    AttemptId, Category, DesiredState, Instance, ObservedState, PendingReason, Runtime,
    RuntimeMode, StartupStage,
    logs::{LogStream, RetainedLog},
    time::UnixMillis,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::{ErrorReport, reason};

use super::Worker;
use capsid_disk::{self as disk, Disk, DiskLease};
use capsid_network as netns;
use capsid_template::transfer;
use crate::worker::IntentStore;
use capsid_transfer::checkpoint as checkpoints;
use capsid_checkpoint::restore;
use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_fault as fault;
use capsid_error::{Error, Result, find, retained_category};

const CONTAINER_COLLECTION: Duration = Duration::from_secs(60);

impl Worker {
    pub fn reconcile(&mut self, store: &mut impl IntentStore) -> Result<()> {
        self.children.retain_mut(|child| match child.try_wait() {
            Ok(Some(_)) => false,
            Ok(None) => true,
            Err(error) => {
                diagnostic::error!("supervisor child {}: {}", child.id(), error.report());
                true
            }
        });
        let instances = store.instances()?;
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

        for instance in &instances {
            if store.management_busy(instance.id)?
                || store.checkpoint_capture_pending(instance.id)?
            {
                continue;
            }
            if let Err(error) = self.reconcile_one(instance, &instances, store) {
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
            .is_some_and(|collected| collected.elapsed() < CONTAINER_COLLECTION)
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

    pub(crate) fn reconcile_one(
        &mut self,
        instance: &Instance,
        all: &[Instance],
        store: &mut impl IntentStore,
    ) -> Result<()> {
        let directory = self.root.attempt(instance.attempt);
        let snapshot = self.recovered_snapshot(instance, &directory)?;
        let mut journal = self.journal.get(instance.attempt)?;
        if journal
            .as_ref()
            .is_some_and(|record| record.cleanup == CleanupState::TerminationConfirmed)
        {
            self.finish_egress(instance, store)?;
        }

        if let Some(record) = &mut journal
            && record.host_boot_id != self.boot
            && self.fence_previous_boot(instance, record, store)?
        {
            return Ok(());
        }

        if instance.desired == DesiredState::Absent {
            return self.remove(instance, &directory, &snapshot, journal, store);
        }

        if let Some(snapshot) = &snapshot
            && snapshot.host_boot_id == self.boot
        {
            self.adopt(instance, &directory, snapshot, journal.as_ref(), store)?;
        }

        // An unknown application result does not prevent collecting execution
        // resources and fencing its grant once termination is actually proven.
        if !journal
            .as_ref()
            .is_some_and(|record| record.cleanup != CleanupState::Pending)
            && self.terminal(instance, &snapshot)?
        {
            self.confirm_stopped(instance, &snapshot)?;
            self.finish_egress(instance, store)?;
            journal = self.journal.get(instance.attempt)?;
        }

        let terminated = journal
            .as_ref()
            .is_some_and(|record| record.cleanup != CleanupState::Pending);
        if (instance.spec.auto_remove || instance.worker.is_some())
            && terminated
            && self.complete(instance, &directory, store)?
        {
            return Ok(());
        }

        if instance.desired == DesiredState::Stopped {
            return self.settle_stopped(instance, &directory, &snapshot, terminated, store);
        }

        self.start(instance, all, &directory, &snapshot, store)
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
        store: &mut impl IntentStore,
    ) -> Result<bool> {
        // Processes from a previous host boot cannot still execute. Keep
        // this proof even if their supervisor metadata was never published.
        record.cleanup = CleanupState::TerminationConfirmed;
        self.journal.put(record)?;
        let observation = ObservedState::Stopped { outcome: None };
        if instance.desired == DesiredState::Running {
            store.observe(
                instance.id,
                instance.attempt,
                ObservedState::Unknown {
                    reason: "host reboot interrupted execution; application outcome is unknown"
                        .to_owned(),
                },
            )?;
            return Ok(true);
        }

        store.observe(instance.id, instance.attempt, observation)?;
        Ok(false)
    }

    fn remove(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        snapshot: &Option<Snapshot>,
        journal: Option<WorkerRecord>,
        store: &mut impl IntentStore,
    ) -> Result<()> {
        if self.live(snapshot)? {
            return self.stop(instance, directory);
        }

        let mut record = journal.unwrap_or_else(|| WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: self.boot.clone(),
            supervisor: snapshot.as_ref().map(|s| s.supervisor.clone()),
            observed: instance.observed.clone(),
            cleanup: CleanupState::Pending,
        });
        if record.cleanup == CleanupState::Pending {
            self.confirm_stopped(instance, snapshot)?;
            self.finish_egress(instance, store)?;
        }

        let _disk = DiskLease::begin_removal(&self.root, Disk::Instance(instance.id))?;
        fault::point(&self.root, "worker_deleting", instance.attempt)?;
        for attempt in store.attempts(instance.id)? {
            self.remove_attempt(instance, attempt.id)?;
        }

        fault::point(&self.root, "worker_deleted_attempt", instance.attempt)?;
        if instance.spec.runtime == Runtime::Docker {
            self.drivers.engine()?.remove(instance.id)?;
        }

        let private = self.root.join("instances").join(instance.id.to_string());
        if private.exists() {
            fs::remove_dir_all(private)?;
        }

        for parent in [
            self.root.attempts(),
            self.root.join("instances"),
            self.root.join("jails/firecracker"),
        ] {
            if parent.exists() {
                capsid_host::sync_directory(parent)?;
            }
        }

        record.observed = ObservedState::Removed;
        record.cleanup = CleanupState::ResourcesRemoved;
        self.journal.put(&record)?;
        store.observe(instance.id, instance.attempt, ObservedState::Removed)?;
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

        let jail = self
            .root
            .join("jails/firecracker")
            .join(attempt.to_string());
        if jail.try_exists()? {
            fs::remove_dir_all(jail)?;
        }

        if attempt != instance.attempt {
            for parent in [self.root.attempts(), self.root.join("jails/firecracker")] {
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

    pub(crate) fn adopt(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        snapshot: &Snapshot,
        journal: Option<&WorkerRecord>,
        store: &mut impl IntentStore,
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
        if owned_service && self.live(&Some(snapshot.clone()))? {
            fault::point(&self.root, "worker_adopting", instance.attempt)?;
        }

        let mut observed = snapshot.observed.clone();
        if !matches!(snapshot.runtime, ProcessState::Exited { .. })
            && !matches!(
                snapshot.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
            && (!capsid_host::process_is_live(&snapshot.supervisor)? || !owned_service)
        {
            observed = ObservedState::Unknown {
                reason: "supervisor or service ownership could not be established before confirming VMM termination"
                    .to_owned(),
            };
        }

        self.journal.put(&WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: self.boot.clone(),
            supervisor: Some(snapshot.supervisor.clone()),
            observed: observed.clone(),
            cleanup: journal.map_or(CleanupState::Pending, |record| record.cleanup),
        })?;
        store.observe(instance.id, instance.attempt, observed)?;
        Ok(())
    }

    fn terminal(&self, instance: &Instance, snapshot: &Option<Snapshot>) -> Result<bool> {
        let terminal = matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) || snapshot.as_ref().is_some_and(|snapshot| {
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

    // Returns whether the controller accepted the completed execution.
    fn complete(
        &self,
        instance: &Instance,
        directory: &AttemptDir,
        store: &mut impl IntentStore,
    ) -> Result<bool> {
        let current = store.instance(instance.id)?;
        if matches!(
            current.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            let read = |name: &str| -> Result<RetainedLog> {
                let log: RetainedLog =
                    capsid_host::read_json_optional(&directory.join(name))?.unwrap_or_default();
                log.validate()?;
                Ok(log)
            };
            let application = read(LogStream::Application.file_name())?;
            let serial = read(LogStream::Serial.file_name())?;
            fault::point(&self.root, "worker_auto_remove", instance.attempt)?;
            if store.complete(instance.id, instance.attempt, &application, &serial)? {
                fault::point(&self.root, "worker_auto_remove_committed", instance.attempt)?;
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn settle_stopped(
        &mut self,
        instance: &Instance,
        directory: &AttemptDir,
        snapshot: &Option<Snapshot>,
        terminated: bool,
        store: &mut impl IntentStore,
    ) -> Result<()> {
        if !terminated && directory.supervisor().exists() {
            self.stop(instance, directory)?;
        }

        if self.live(snapshot)? {
            return self.stop(instance, directory);
        }

        if !terminated && snapshot.is_none() && directory.launch_intent().exists() {
            self.retry_bootstrap(instance, store)?;
            return Ok(());
        }

        if !terminated {
            self.confirm_stopped(instance, snapshot)?;
            self.finish_egress(instance, store)?;
        }

        if !matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            store.observe(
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
        snapshot: &Option<Snapshot>,
        store: &mut impl IntentStore,
    ) -> Result<()> {
        if !matches!(instance.observed, ObservedState::Pending { .. }) {
            return Ok(());
        }

        if instance.worker.is_some() {
            let manifest = self.root.image(&instance.spec.image).manifest();
            if fs::symlink_metadata(&manifest)
                .ignore_not_found()?
                .is_none()
            {
                return Ok(());
            }

            // The worker's execution poll fetches bundles from the controller.
            if instance
                .spec
                .bundles
                .iter()
                .any(|mount| !self.root.bundle(&mount.bundle).is_file())
            {
                return Ok(());
            }

            // It fetches the template disk that the instance starts from too.
            if instance
                .spec
                .template
                .as_ref()
                .is_some_and(|disk| !transfer::present(&self.root, disk.id))
            {
                return Ok(());
            }

            // And a checkpoint that another worker captured, once the
            // controllers hold its export.
            if store
                .checkpoint_restore_source(instance.id, instance.attempt)?
                .is_some_and(|source| !checkpoints::present(&self.root, source.checkpoint))
            {
                return Ok(());
            }
        }

        if directory.launch_intent().exists() {
            if snapshot.is_none() {
                self.retry_bootstrap(instance, store)?;
            }
            return Ok(());
        }

        if let Err(error) = fault::admit(&self.root, instance.attempt)
            .and_then(|()| self.validate(&instance.spec))
            .and_then(|()| self.admit(instance, all))
        {
            return Self::admission_failed(instance, &error, store);
        }

        self.reserve_attempt(instance)?;
        fault::point(&self.root, "worker_reserved", instance.attempt)?;
        if let Err(error) = self.prepare_and_launch(instance, store) {
            return Self::launch_failed(instance, directory, &error, store);
        }
        Ok(())
    }

    fn admission_failed(
        instance: &Instance,
        error: &Error,
        store: &mut impl IntentStore,
    ) -> Result<()> {
        if error.category() == Category::Busy {
            let pending = ObservedState::Pending {
                stage: match instance.observed {
                    ObservedState::Pending { stage, .. } => stage,
                    _ => StartupStage::Admission,
                },
                reason: Some(
                    find::<PendingReason>(error)
                        .copied()
                        .unwrap_or(PendingReason::ResourceCapacity),
                ),
            };
            if instance.observed != pending {
                store.observe(instance.id, instance.attempt, pending)?;
            }
            return Ok(());
        }

        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Failed {
                code: retained_category(error),
                stage: StartupStage::Admission,
                reason: reason::of(&error),
            },
        )?;
        Ok(())
    }

    fn launch_failed(
        instance: &Instance,
        directory: &AttemptDir,
        error: &Error,
        store: &mut impl IntentStore,
    ) -> Result<()> {
        if error.category() == Category::Busy
            && !retained_category(error).is_some_and(Category::is_terminal_startup_rejection)
            && !directory.launch_intent().exists()
        {
            let pending = ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(
                    find::<PendingReason>(error)
                        .copied()
                        .unwrap_or(PendingReason::PreparationUnavailable),
                ),
            };
            if instance.observed != pending {
                store.observe(instance.id, instance.attempt, pending)?;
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
                code: retained_category(error),
                stage: StartupStage::Preparation,
                reason: reason::of(&error),
            }
        };
        store.observe(instance.id, instance.attempt, observed)?;
        Ok(())
    }

    pub(crate) fn live(&self, snapshot: &Option<Snapshot>) -> Result<bool> {
        let Some(snapshot) = snapshot else {
            return Ok(false);
        };
        if snapshot.host_boot_id != self.boot {
            return Ok(false);
        }

        if capsid_host::process_is_live(&snapshot.supervisor)? {
            return Ok(true);
        }
        match &snapshot.runtime {
            ProcessState::Running { process } => Ok(capsid_host::process_is_live(process)?),
            _ => Ok(false),
        }
    }

    pub(crate) fn service_owns(&self, instance: &Instance, snapshot: &Snapshot) -> Result<bool> {
        if self.mode != RuntimeMode::Jailed
            || matches!(snapshot.runtime, ProcessState::Exited { .. })
        {
            return Ok(true);
        }

        let Some(unit) = systemd::show(instance.attempt)? else {
            return Ok(false);
        };
        let cgroup = systemd::control_group(instance.attempt);
        if unit.main_pid != Some(snapshot.supervisor.pid)
            || unit.control_group.as_ref() != Some(&cgroup)
            || !unit.is_running()
        {
            return Ok(false);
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

    pub(crate) fn finish_egress(
        &self,
        instance: &Instance,
        store: &mut impl IntentStore,
    ) -> Result<()> {
        if instance.spec.egress.policy().is_some() {
            let scope = Scope {
                cluster: None,
                node: self.journal.node_id()?,
                instance: instance.id,
                attempt: instance.attempt,
            };
            let proof = self.journal.get(instance.attempt)?;
            store.finish_egress(scope, proof)?;
        }
        Ok(())
    }

    pub(crate) fn confirm_stopped(
        &mut self,
        instance: &Instance,
        snapshot: &Option<Snapshot>,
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

        if self.mode == RuntimeMode::DiagnosticUnjailed
            && (snapshot.is_none()
                || snapshot
                    .as_ref()
                    .is_some_and(|s| s.host_boot_id == self.boot && s.creation_uncertain()))
            && self.root.attempt(instance.attempt).launch_intent().exists()
        {
            return Err(Error::internal(
                "VMM creation has no authoritative result; termination remains uncertain",
            ));
        }

        if self.mode == RuntimeMode::Jailed {
            if !systemd::is_inactive(instance.attempt)? {
                return Err(Error::internal(
                    "systemd has not confirmed the VM service stopped",
                ));
            }
            if systemd::cgroup_directory(instance.attempt).exists() {
                return Err(Error::internal("VM cgroup cleanup remains pending"));
            }
        }

        netns::cleanup(&self.root.attempt(instance.attempt), instance.attempt)?;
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
                supervisor: snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.supervisor.clone()),
                observed: instance.observed.clone(),
                cleanup: CleanupState::Pending,
            });
        record.cleanup = CleanupState::TerminationConfirmed;
        self.journal.put(&record)?;
        Ok(())
    }

    pub(crate) fn stop(&self, instance: &Instance, directory: &AttemptDir) -> Result<()> {
        if !directory.stop().exists() {
            capsid_host::atomic_json(
                &directory.stop(),
                &StopIntent {
                    requested_ms: UnixMillis::now().as_ms(),
                    grace_ms: 1500,
                },
            )?;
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

        if self.mode == RuntimeMode::Jailed {
            // The service supervisor handles the normal deadline. systemd remains
            // the authority if a supervisor was killed and only its VMM survived.
            let snapshot = capsid_host::read_json_optional::<Snapshot>(&directory.status())?;
            if let Some(snapshot) = snapshot
                && !capsid_host::process_is_live(&snapshot.supervisor)?
            {
                systemd::stop(instance.attempt)?;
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
