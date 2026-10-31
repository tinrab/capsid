//! Old attempts remain discoverable until filesystem cleanup is durable.

use super::Worker;
use crate::{
    disk,
    domain::{Attempt, CleanupState, WorkerRecord},
    fault, host,
    store::{ControllerStore, WorkerJournal},
    supervisor::{ProcessState, Snapshot},
    versions,
};
use std::{
    fs::{self, File},
    io,
};

impl Worker {
    /// Collect bounded old histories without touching current disks or VM attempts.
    pub(crate) fn collect_history(&mut self, store: &mut ControllerStore) -> io::Result<()> {
        // Finish a crash between the controller commit and journal deletion.
        for record in self.journal.list().map_err(io::Error::other)? {
            if record.cleanup == CleanupState::ResourcesRemoved
                && !store
                    .retains_attempt(record.attempt)
                    .map_err(io::Error::other)?
            {
                self.journal
                    .forget_removed(record.attempt)
                    .map_err(io::Error::other)?;
            }
        }
        for attempt in store
            .history_candidates(self.history_cursor)
            .map_err(io::Error::other)?
        {
            self.history_cursor = Some(attempt.instance);
            if store
                .checkpoint_pins_attempt(attempt.id)
                .map_err(io::Error::other)?
            {
                continue;
            }
            if store
                .get(&attempt.instance.to_string())
                .map_err(io::Error::other)?
                .worker
                .is_some()
            {
                continue;
            }
            if let Err(error) = self.collect_attempt(store, &attempt) {
                // One blocked owner must not prevent other instances' collection
                // or ordinary stop and removal from progressing.
                eprintln!("attempt history {}: {error}", attempt.id);
            }
        }
        Ok(())
    }

    fn collect_attempt(
        &mut self,
        store: &mut ControllerStore,
        attempt: &Attempt,
    ) -> io::Result<()> {
        self.collect_attempt_files(attempt)?;
        store.prune_attempt(attempt).map_err(io::Error::other)?;
        fault::checkpoint(&self.root, "history_committed", attempt.id)?;
        self.journal
            .forget_removed(attempt.id)
            .map_err(io::Error::other)
    }

    pub(crate) fn collect_remote_history(&mut self, intents: &mut WorkerJournal) -> io::Result<()> {
        for attempt in intents.execution_collections(self.history_cursor)? {
            self.history_cursor = Some(attempt.instance);
            match self
                .collect_attempt_files(&attempt)
                .and_then(|record| intents.collected_execution(&record))
            {
                Ok(()) => {}
                Err(error) => eprintln!("remote attempt history {}: {error}", attempt.id),
            }
        }
        Ok(())
    }

    fn collect_attempt_files(&mut self, attempt: &Attempt) -> io::Result<WorkerRecord> {
        let mut record = self
            .journal
            .get(attempt.id)
            .map_err(io::Error::other)?
            .filter(|record| {
                record.instance == attempt.instance && record.cleanup != CleanupState::Pending
            })
            .ok_or_else(|| io::Error::other("historical attempt has no termination proof"))?;
        if record.cleanup == CleanupState::ResourcesRemoved {
            return Ok(record);
        }
        let directory = self.root.join("attempts").join(attempt.id.to_string());
        match host::read_json::<Snapshot>(&directory.join("status.json")) {
            Ok(snapshot) => {
                if snapshot.attempt != attempt.id || !snapshot.schema_version == versions::STATE {
                    return Err(io::Error::other(
                        "historical snapshot identity or version mismatch",
                    ));
                }
                if snapshot.host_boot_id == self.boot {
                    let vmm_live = match &snapshot.runtime {
                        ProcessState::Running { process } => host::process_is_live(process)?,
                        _ => false,
                    };
                    if host::process_is_live(&snapshot.supervisor)? || vmm_live {
                        return Err(io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "historical execution is still live",
                        ));
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        fault::checkpoint(&self.root, "history_collecting", attempt.id)?;
        disk::collect_attempt(&self.root, attempt.id)?;
        for parent in [
            self.root.join("attempts"),
            self.root.join("jails/firecracker"),
        ] {
            let path = parent.join(attempt.id.to_string());
            match fs::remove_dir_all(&path) {
                Ok(()) => File::open(&parent)?.sync_all()?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    // A prior deletion may have crashed before syncing its parent.
                    if parent.exists() {
                        File::open(&parent)?.sync_all()?;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        record.cleanup = CleanupState::ResourcesRemoved;
        self.journal.save(&record).map_err(io::Error::other)?;
        fault::checkpoint(&self.root, "history_files_removed", attempt.id)?;
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::ObservedState;
    use crate::domain::{InstanceSpec, OperationKind, ProcessIdentity, RequestId};
    use crate::{runtime::Firecracker, supervisor};

    use crate::worker::DriverPaths;
    use crate::worker::RuntimeMode;
    use std::process::Command;

    #[test]
    fn collection_requires_journal_proof_and_actual_process_death_and_preserves_current_files()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let state = directory.path().join("state");
        supervisor::private_directory(&state)?;
        let root = state.as_path();
        let mut store = ControllerStore::open(&root.join("controller.db"))?;
        let mut worker = Worker::open(
            root.to_owned(),
            RuntimeMode::DiagnosticUnjailed,
            DriverPaths {
                cell: "unused".into(),
                firecracker: Some(Firecracker {
                    firecracker: "unused".into(),
                    jailer: "unused".into(),
                }),
                docker: None,
            },
        )?;
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"history", "image":"a".repeat(64), "argv":["/bin/false"], "env":{},
            "resources":crate::domain::ResourceLimits::default()
        }))?;
        let first = store.create(RequestId::new(), spec)?.instance;
        for _ in 0..crate::retention::HISTORY_CAPACITY {
            let value = store.get("history")?;
            store.observe(
                value.id,
                value.attempt,
                ObservedState::Stopped { outcome: None },
            )?;
            store.request(value.id, RequestId::new(), OperationKind::Start)?;
        }
        let attempt = store.history_candidates(None)?.remove(0);
        let path = root.join("attempts").join(attempt.id.to_string());
        fs::create_dir(&path)?;
        fs::write(path.join("sentinel"), "old")?;
        assert!(worker.collect_attempt(&mut store, &attempt).is_err());
        let record = WorkerRecord {
            instance: first.id,
            attempt: first.attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: None,
            observed: first.observed.clone(),
            cleanup: CleanupState::TerminationConfirmed,
        };
        worker.journal.save(&record)?;
        let mut snapshot = Snapshot {
            schema_version: versions::STATE,
            attempt: attempt.id,
            host_boot_id: worker.boot.clone(),
            supervisor: host::process_identity(std::process::id())?,
            runtime: ProcessState::NotStarted,
            disk_claims: supervisor::DiskClaimState::Unclaimed,
            observed: ObservedState::Stopped { outcome: None },
        };
        host::atomic_json(&path.join("status.json"), &snapshot)?;
        assert!(worker.collect_attempt(&mut store, &attempt).is_err());
        assert!(path.join("sentinel").exists());
        snapshot.supervisor = ProcessIdentity {
            pid: std::process::id(),
            start_ticks: 0,
        };
        let mut child = Command::new("sleep").arg("30").spawn()?;
        snapshot.runtime = ProcessState::Running {
            process: host::process_identity(child.id())?,
        };
        host::atomic_json(&path.join("status.json"), &snapshot)?;
        let blocked = worker.collect_attempt(&mut store, &attempt);
        child.kill()?;
        child.wait()?;
        assert!(blocked.is_err());
        let current = store.get("history")?;
        let retained = root.join("attempts").join(current.attempt.to_string());
        fs::create_dir(&retained)?;
        fs::write(retained.join("sentinel"), "current")?;
        worker.collect_attempt(&mut store, &attempt)?;
        worker.collect_history(&mut store)?;
        assert!(!path.exists());
        assert_eq!(fs::read(retained.join("sentinel"))?, b"current");
        assert!(worker.journal.get(attempt.id)?.is_none());
        assert_eq!(store.get("history")?.pruned_attempts, 1);
        Ok(())
    }
}
