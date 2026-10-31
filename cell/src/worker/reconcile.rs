//! Reconciliation of accepted intent with supervisor observations and termination proof.

use super::Worker;
use crate::{
    checkpoint::restore,
    disk::{self, Disk, DiskLease},
    domain::{
        CleanupState, DesiredState, Instance, ObservedState, PendingReason, Runtime, StartupStage,
        WorkerRecord,
    },
    egress::{self, grants::Scope},
    error::Category,
    fault, host,
    logs::RetainedLog,
    runtime::docker,
    supervisor::{ProcessState, RuntimeMode, Snapshot, StopIntent, SupervisorConfig},
    versions,
    worker::IntentStore,
};
use std::{
    fs::{self, File},
    io,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

const CONTAINER_COLLECTION: Duration = Duration::from_secs(60);

impl Worker {
    /// Reconcile each retained instance. Existing attempts are adopted or stopped, never silently rerun.
    pub fn reconcile(&mut self, store: &mut impl IntentStore) -> io::Result<()> {
        self.children.retain_mut(|child| match child.try_wait() {
            Ok(Some(_)) => false,
            Ok(None) => true,
            Err(error) => {
                eprintln!("supervisor child {}: {error}", child.id());
                true
            }
        });
        let instances = store.instances()?;
        let node = self.journal.node_id().map_err(io::Error::other)?;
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
            eprintln!("docker container collection: {error}");
        }
        for instance in &instances {
            if store.management_busy(instance.id)?
                || store.checkpoint_capture_pending(instance.id)?
            {
                continue;
            }
            if let Err(error) = self.reconcile_one(instance, &instances, store) {
                eprintln!("worker instance {}: {error}", instance.id);
            }
        }
        Ok(())
    }

    /// Remove containers whose instance this worker no longer retains, at most
    /// once per `CONTAINER_COLLECTION`.
    fn collect_containers(&mut self, instances: &[Instance]) -> io::Result<()> {
        let Some(settings) = &self.paths.docker else {
            return Ok(());
        };
        if self
            .containers_collected
            .is_some_and(|collected| collected.elapsed() < CONTAINER_COLLECTION)
        {
            return Ok(());
        }
        self.containers_collected = Some(Instant::now());
        for orphan in docker::instances(&settings.socket, &self.root)? {
            if !instances.iter().any(|instance| instance.id == orphan) {
                docker::remove(&settings.socket, orphan)?;
            }
        }
        docker::collect_images(&settings.socket, &self.root)
    }

    pub(super) fn reconcile_one(
        &mut self,
        instance: &Instance,
        all: &[Instance],
        store: &mut impl IntentStore,
    ) -> io::Result<()> {
        let directory = self
            .root
            .join("attempts")
            .join(instance.attempt.to_string());
        let snapshot = match host::read_json::<Snapshot>(&directory.join("status.json")) {
            Ok(value)
                if value.attempt == instance.attempt && value.schema_version == versions::STATE =>
            {
                Some(value)
            }
            Ok(_) => {
                return Err(io::Error::other(
                    "supervisor snapshot identity does not match",
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        let snapshot = if let Some(observed) = &snapshot
            && observed.host_boot_id == self.boot
            && !host::process_is_live(&observed.supervisor)?
        {
            let final_snapshot: Snapshot = host::read_json(&directory.join("status.json"))?;
            if final_snapshot.attempt != observed.attempt
                || final_snapshot.supervisor != observed.supervisor
                || final_snapshot.host_boot_id != observed.host_boot_id
                || !final_snapshot.schema_version == versions::STATE
            {
                return Err(io::Error::other(
                    "supervisor snapshot changed owners during recovery",
                ));
            }
            disk::recover_formatter(&self.root, instance.id, &final_snapshot)?;
            Some(final_snapshot)
        } else {
            snapshot
        };
        let mut journal = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?;
        if journal
            .as_ref()
            .is_some_and(|record| record.cleanup == CleanupState::TerminationConfirmed)
        {
            self.finish_egress(instance, store)?;
        }
        if let Some(record) = &mut journal
            && record.host_boot_id != self.boot
        {
            // Processes from a previous host boot cannot still execute. Keep
            // this proof even if their supervisor metadata was never published.
            record.cleanup = CleanupState::TerminationConfirmed;
            self.journal.save(record).map_err(io::Error::other)?;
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
                return Ok(());
            }
            store.observe(instance.id, instance.attempt, observation)?;
        }
        if instance.desired == DesiredState::Absent {
            if self.live(&snapshot)? {
                return self.stop(instance, &directory);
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
                self.confirm_stopped(instance, &snapshot)?;
                self.finish_egress(instance, store)?;
            }
            let _disk = DiskLease::begin_removal(&self.root, Disk::Instance(instance.id))?;
            fault::checkpoint(&self.root, "worker_deleting", instance.attempt)?;
            for attempt in store.attempts(instance.id)? {
                if attempt.id != instance.attempt {
                    let previous = self.journal.get(attempt.id).map_err(io::Error::other)?;
                    if previous.is_none_or(|record| {
                        record.instance != instance.id || record.cleanup == CleanupState::Pending
                    }) {
                        return Err(io::Error::other(
                            "prior attempt cleanup has no termination proof",
                        ));
                    }
                }
                disk::collect_attempt(&self.root, attempt.id)?;
                let owned = self.root.join("attempts").join(attempt.id.to_string());
                if owned.try_exists()? {
                    fs::remove_dir_all(owned)?;
                }
                let jail = self
                    .root
                    .join("jails/firecracker")
                    .join(attempt.id.to_string());
                if jail.try_exists()? {
                    fs::remove_dir_all(jail)?;
                }
                if attempt.id != instance.attempt {
                    for parent in [
                        self.root.join("attempts"),
                        self.root.join("jails/firecracker"),
                    ] {
                        if parent.exists() {
                            File::open(parent)?.sync_all()?;
                        }
                    }
                    if let Some(mut previous) =
                        self.journal.get(attempt.id).map_err(io::Error::other)?
                    {
                        previous.cleanup = CleanupState::ResourcesRemoved;
                        self.journal.save(&previous).map_err(io::Error::other)?;
                    }
                }
            }
            fault::checkpoint(&self.root, "worker_deleted_attempt", instance.attempt)?;
            if instance.spec.runtime == Runtime::Docker {
                docker::remove(&self.paths.docker()?.socket, instance.id)?;
            }
            let private = self.root.join("instances").join(instance.id.to_string());
            if private.exists() {
                fs::remove_dir_all(private)?;
            }
            for parent in [
                self.root.join("attempts"),
                self.root.join("instances"),
                self.root.join("jails/firecracker"),
            ] {
                if parent.exists() {
                    File::open(parent)?.sync_all()?;
                }
            }
            record.observed = ObservedState::Removed;
            record.cleanup = CleanupState::ResourcesRemoved;
            self.journal.save(&record).map_err(io::Error::other)?;
            store.observe(instance.id, instance.attempt, ObservedState::Removed)?;
            return Ok(());
        }
        if let Some(snapshot) = &snapshot {
            let valid_boot = snapshot.host_boot_id == self.boot;
            if valid_boot {
                if !host::process_is_live(&snapshot.supervisor)?
                    && matches!(snapshot.runtime, ProcessState::Running { .. })
                {
                    // A dead supervisor cannot enforce guest/network lifetime.
                    // Stop its owned VMM while keeping the application unknown.
                    self.stop(instance, &directory)?;
                }
                let owned_service = self.service_owns(instance, snapshot)?;
                if owned_service && self.live(&Some(snapshot.clone()))? {
                    fault::checkpoint(&self.root, "worker_adopting", instance.attempt)?;
                }
                let mut observed = snapshot.observed.clone();
                if !matches!(snapshot.runtime, ProcessState::Exited { .. })
                    && !matches!(
                        snapshot.observed,
                        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                    )
                    && (!host::process_is_live(&snapshot.supervisor)? || !owned_service)
                {
                    observed = ObservedState::Unknown {
                        reason: "supervisor or service ownership could not be established before confirming VMM termination"
                            .to_owned(),
                    };
                }
                self.journal
                    .save(&WorkerRecord {
                        instance: instance.id,
                        attempt: instance.attempt,
                        host_boot_id: self.boot.clone(),
                        supervisor: Some(snapshot.supervisor.clone()),
                        observed: observed.clone(),
                        cleanup: journal
                            .as_ref()
                            .map_or(CleanupState::Pending, |record| record.cleanup),
                    })
                    .map_err(io::Error::other)?;
                store.observe(instance.id, instance.attempt, observed)?;
            }
        }
        // An unknown application result does not prevent collecting execution
        // resources and fencing its grant once termination is actually proven.
        if !journal
            .as_ref()
            .is_some_and(|record| record.cleanup != CleanupState::Pending)
            && (matches!(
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
            }))
            && !self.live(&snapshot)?
        {
            self.confirm_stopped(instance, &snapshot)?;
            self.finish_egress(instance, store)?;
            journal = self
                .journal
                .get(instance.attempt)
                .map_err(io::Error::other)?;
        }
        if (instance.spec.auto_remove || instance.worker.is_some())
            && journal
                .as_ref()
                .is_some_and(|record| record.cleanup != CleanupState::Pending)
        {
            let current = store.instance(instance.id)?;
            if matches!(
                current.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) {
                let read = |name: &str| -> io::Result<RetainedLog> {
                    let log: RetainedLog = match host::read_json(&directory.join(name)) {
                        Ok(log) => log,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => Default::default(),
                        Err(error) => return Err(error),
                    };
                    log.validate()?;
                    Ok(log)
                };
                let application = read("application-log.json")?;
                let serial = read("serial-log.json")?;
                fault::checkpoint(&self.root, "worker_auto_remove", instance.attempt)?;
                if store.complete(instance.id, instance.attempt, &application, &serial)? {
                    fault::checkpoint(
                        &self.root,
                        "worker_auto_remove_committed",
                        instance.attempt,
                    )?;
                }
                return Ok(());
            }
        }
        if instance.desired == DesiredState::Stopped {
            let termination_confirmed = journal
                .as_ref()
                .is_some_and(|record| record.cleanup != CleanupState::Pending);
            if !termination_confirmed && directory.join("supervisor.json").exists() {
                self.stop(instance, &directory)?;
            }
            if self.live(&snapshot)? {
                return self.stop(instance, &directory);
            }
            if !termination_confirmed
                && snapshot.is_none()
                && directory.join("launch.intent").exists()
            {
                self.retry_bootstrap(instance, store)?;
                return Ok(());
            }
            if !termination_confirmed {
                self.confirm_stopped(instance, &snapshot)?;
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
            return Ok(());
        }
        if !matches!(instance.observed, ObservedState::Pending { .. }) {
            return Ok(());
        }
        if instance.worker.is_some() {
            match fs::symlink_metadata(
                self.root
                    .join("images")
                    .join(&instance.spec.image)
                    .join("prepared.json"),
            ) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
                Ok(_) => {}
            }
        }
        if directory.join("launch.intent").exists() {
            if snapshot.is_none() {
                self.retry_bootstrap(instance, store)?;
            }
            return Ok(());
        }
        if let Err(error) = fault::admit(&self.root, instance.attempt)
            .and_then(|()| self.validate(&instance.spec))
            .and_then(|()| self.admit(instance, all))
        {
            if error.kind() == io::ErrorKind::WouldBlock {
                let pending = ObservedState::Pending {
                    stage: match instance.observed {
                        ObservedState::Pending { stage, .. } => stage,
                        _ => StartupStage::Admission,
                    },
                    reason: Some(
                        PendingReason::from_io(&error).unwrap_or(PendingReason::ResourceCapacity),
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
                    code: Category::retained(&error),
                    stage: StartupStage::Admission,
                    reason: error.to_string(),
                },
            )?;
            return Ok(());
        }
        self.reserve_attempt(instance)?;
        fault::checkpoint(&self.root, "worker_reserved", instance.attempt)?;
        if let Err(error) = self.prepare_and_launch(instance, store) {
            if error.kind() == io::ErrorKind::WouldBlock
                && !Category::retained(&error).is_some_and(Category::is_terminal_startup_rejection)
                && !directory.join("launch.intent").exists()
            {
                let pending = ObservedState::Pending {
                    stage: StartupStage::Preparation,
                    reason: Some(
                        PendingReason::from_io(&error)
                            .unwrap_or(PendingReason::PreparationUnavailable),
                    ),
                };
                if instance.observed != pending {
                    store.observe(instance.id, instance.attempt, pending)?;
                }
                return Ok(());
            }
            // No launch is replayed after an uncertain external process-creation response.
            let observed = if directory.join("launch.intent").exists() {
                ObservedState::Unknown {
                    reason: format!("launch did not complete: {error}"),
                }
            } else {
                ObservedState::Failed {
                    code: Category::retained(&error),
                    stage: StartupStage::Preparation,
                    reason: error.to_string(),
                }
            };
            store.observe(instance.id, instance.attempt, observed)?;
        }
        Ok(())
    }

    pub(super) fn live(&self, snapshot: &Option<Snapshot>) -> io::Result<bool> {
        let Some(snapshot) = snapshot else {
            return Ok(false);
        };
        if snapshot.host_boot_id != self.boot {
            return Ok(false);
        }
        if host::process_is_live(&snapshot.supervisor)? {
            return Ok(true);
        }
        match &snapshot.runtime {
            ProcessState::Running { process } => host::process_is_live(process),
            _ => Ok(false),
        }
    }

    pub(super) fn service_owns(
        &self,
        instance: &Instance,
        snapshot: &Snapshot,
    ) -> io::Result<bool> {
        if self.mode != RuntimeMode::Jailed
            || matches!(snapshot.runtime, ProcessState::Exited { .. })
        {
            return Ok(true);
        }
        let output = Command::new("systemctl")
            .args([
                "show",
                "--property=MainPID",
                "--property=ControlGroup",
                "--property=ActiveState",
            ])
            .arg(instance.attempt.unit_name())
            .output()?;
        if !output.status.success() {
            return Ok(false);
        }
        let properties = String::from_utf8_lossy(&output.stdout);
        let property = |name: &str| properties.lines().find_map(|line| line.strip_prefix(name));
        let cgroup = format!("/system.slice/{}", instance.attempt.unit_name());
        if property("MainPID=").and_then(|pid| pid.parse::<u32>().ok())
            != Some(snapshot.supervisor.pid)
            || property("ControlGroup=") != Some(cgroup.as_str())
            || !matches!(property("ActiveState="), Some("active" | "activating"))
        {
            return Ok(false);
        }
        if let ProcessState::Running { process } = &snapshot.runtime {
            let membership = match fs::read_to_string(format!("/proc/{}/cgroup", process.pid)) {
                Ok(value) => value,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(error),
            };
            if !host::process_is_live(process)?
                || !membership.lines().any(|line| {
                    line.strip_prefix("0::").is_some_and(|path| {
                        path == cgroup
                            || path
                                .strip_prefix(&cgroup)
                                .is_some_and(|suffix| suffix.starts_with('/'))
                    })
                })
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn finish_egress(
        &self,
        instance: &Instance,
        store: &mut impl IntentStore,
    ) -> io::Result<()> {
        if instance.spec.egress.policy().is_some() {
            let scope = Scope {
                cluster: None,
                node: self.journal.node_id().map_err(io::Error::other)?,
                instance: instance.id,
                attempt: instance.attempt,
            };
            let proof = self
                .journal
                .get(instance.attempt)
                .map_err(io::Error::other)?;
            store.finish_egress(scope, proof)?;
        }
        Ok(())
    }

    pub(super) fn confirm_stopped(
        &mut self,
        instance: &Instance,
        snapshot: &Option<Snapshot>,
    ) -> io::Result<()> {
        if snapshot.is_none()
            && self
                .journal
                .get(instance.attempt)
                .map_err(io::Error::other)?
                .is_some_and(|record| {
                    record.cleanup == CleanupState::Pending && record.supervisor.is_some()
                })
        {
            return Err(io::Error::other(
                "supervisor metadata missing; recorded execution termination remains unconfirmed",
            ));
        }
        if self.live(snapshot)? {
            return Err(io::Error::other("execution is still live"));
        }
        if let Some(snapshot) = snapshot
            && !disk::preparation_terminated(&self.root, instance.id, snapshot)?
        {
            return Err(io::Error::other(
                "application disk writer termination remains unconfirmed",
            ));
        }
        if self.mode == RuntimeMode::DiagnosticUnjailed
            && (snapshot.is_none()
                || snapshot
                    .as_ref()
                    .is_some_and(|s| s.host_boot_id == self.boot && s.creation_uncertain()))
            && self
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("launch.intent")
                .exists()
        {
            return Err(io::Error::other(
                "VMM creation has no authoritative result; termination remains uncertain",
            ));
        }
        if self.mode == RuntimeMode::Jailed {
            let output = Command::new("systemctl")
                .args(["show", "--property=ActiveState", "--value"])
                .arg(instance.attempt.unit_name())
                .output()?;
            let state = String::from_utf8_lossy(&output.stdout);
            if !output.status.success() || !matches!(state.trim(), "inactive" | "failed") {
                return Err(io::Error::other(
                    "systemd has not confirmed the VM service stopped",
                ));
            }
            if Path::new("/sys/fs/cgroup/system.slice")
                .join(instance.attempt.unit_name())
                .exists()
            {
                return Err(io::Error::other("VM cgroup cleanup remains pending"));
            }
        }
        egress::cleanup(
            &self
                .root
                .join("attempts")
                .join(instance.attempt.to_string()),
            instance.attempt,
        )?;
        let config_path = self
            .root
            .join("attempts")
            .join(instance.attempt.to_string())
            .join("supervisor.json");
        match host::read_json::<SupervisorConfig>(&config_path) {
            Ok(config) if config.instance == instance.id && config.attempt == instance.attempt => {
                restore::release_inputs(&self.root, &config)?;
            }
            Ok(_) => {
                return Err(io::Error::other(
                    "checkpoint cleanup changed its attempt owner",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut record = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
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
        self.journal.save(&record).map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) fn stop(&self, instance: &Instance, directory: &Path) -> io::Result<()> {
        if !directory.join("stop.json").exists() {
            host::atomic_json(
                &directory.join("stop.json"),
                &StopIntent {
                    requested_ms: host::unix_millis()?,
                    grace_ms: 1500,
                },
            )?;
        }
        if instance.spec.runtime == Runtime::Docker {
            if let Ok(snapshot) = host::read_json::<Snapshot>(&directory.join("status.json"))
                && !host::process_is_live(&snapshot.supervisor)?
                && matches!(snapshot.runtime, ProcessState::Running { .. })
            {
                docker::kill(&self.paths.docker()?.socket, instance.id)?;
            }
            return Ok(());
        }
        if self.mode == RuntimeMode::Jailed {
            // The service supervisor handles the normal deadline. systemd remains
            // the authority if a supervisor was killed and only its VMM survived.
            let snapshot = match host::read_json::<Snapshot>(&directory.join("status.json")) {
                Ok(snapshot) => Some(snapshot),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            if let Some(snapshot) = snapshot
                && !host::process_is_live(&snapshot.supervisor)?
            {
                let status = Command::new("systemctl")
                    .arg("stop")
                    .arg(instance.attempt.unit_name())
                    .status()?;
                if !status.success() {
                    return Err(io::Error::other("systemd could not stop the VM unit"));
                }
            }
        } else if let Ok(snapshot) = host::read_json::<Snapshot>(&directory.join("status.json"))
            && snapshot.host_boot_id == self.boot
            && !host::process_is_live(&snapshot.supervisor)?
            && let ProcessState::Running { process } = &snapshot.runtime
        {
            host::terminate_process(process)?;
        }
        Ok(())
    }
}
