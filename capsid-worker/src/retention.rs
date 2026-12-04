use std::{fs, io, path::Path};

use capsid_host::{StateLayout, diagnostic};
use capsid_model::{
    Attempt, versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::ErrorReport;
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;

use super::Worker;
use capsid_disk as disk;
use capsid_attempt::{ProcessState, Snapshot};
use capsid_fault as fault;
use capsid_error::{Error, Result};

pub const METADATA_HEADROOM: u64 = 16 * 1024 * 1024;

pub fn admit_metadata(root: &Path) -> Result<()> {
    for path in [root.controller_db(), root.worker_db()] {
        let space = rustix::fs::statvfs(path.as_path())?;
        if space.f_bavail.saturating_mul(space.f_frsize) < METADATA_HEADROOM {
            return Err(Error::busy(
                "insufficient metadata disk headroom; free storage before starting another attempt",
            ));
        }
    }
    Ok(())
}

impl Worker {
    pub fn collect_history(&mut self, store: &mut ControllerStore) -> Result<()> {
        // Finish a crash between the controller commit and journal deletion.
        for record in self.journal.list()? {
            if record.cleanup == CleanupState::ResourcesRemoved
                && !store.retains_attempt(record.attempt)?
            {
                self.journal.forget_removed(record.attempt)?;
            }
        }

        for attempt in store.list_history_candidates(self.history_cursor)? {
            self.history_cursor = Some(attempt.instance);
            if store.checkpoint_pins_attempt(attempt.id)? {
                continue;
            }

            if store.find_instance(attempt.instance)?.worker.is_some() {
                continue;
            }
            if let Err(error) = self.collect_attempt(store, &attempt) {
                // One blocked owner must not prevent other instances' collection
                // or ordinary stop and removal from progressing.
                diagnostic::error!("attempt history {}: {}", attempt.id, error.report());
            }
        }
        Ok(())
    }

    fn collect_attempt(&mut self, store: &mut ControllerStore, attempt: &Attempt) -> Result<()> {
        self.collect_attempt_files(attempt)?;
        store.prune_attempt(attempt)?;
        fault::point(&self.root, "history_committed", attempt.id)?;
        self.journal.forget_removed(attempt.id).map_err(Error::from)
    }

    pub fn collect_remote_history(&mut self, intents: &mut WorkerJournal) -> Result<()> {
        for attempt in intents.list_execution_collections(self.history_cursor)? {
            self.history_cursor = Some(attempt.instance);
            match self
                .collect_attempt_files(&attempt)
                .and_then(|record| Ok(intents.collected_execution(&record)?))
            {
                Ok(()) => {}
                Err(error) => {
                    diagnostic::error!("remote attempt history {}: {}", attempt.id, error.report())
                }
            }
        }
        Ok(())
    }

    fn collect_attempt_files(&mut self, attempt: &Attempt) -> Result<WorkerRecord> {
        let mut record = self
            .journal
            .get(attempt.id)?
            .filter(|record| {
                record.instance == attempt.instance && record.cleanup != CleanupState::Pending
            })
            .ok_or_else(|| Error::internal("historical attempt has no termination proof"))?;
        if record.cleanup == CleanupState::ResourcesRemoved {
            return Ok(record);
        }

        let directory = self.root.attempt(attempt.id);
        if let Some(snapshot) = capsid_host::read_json_optional::<Snapshot>(&directory.status())? {
            if snapshot.attempt != attempt.id || snapshot.schema_version != versions::STATE_RECORD {
                return Err(Error::internal(
                    "historical snapshot identity or version mismatch",
                ));
            }
            if snapshot.host_boot_id == self.boot {
                let vmm_live = match &snapshot.runtime {
                    ProcessState::Running { process } => capsid_host::process_is_live(process)?,
                    _ => false,
                };
                if capsid_host::process_is_live(&snapshot.supervisor)? || vmm_live {
                    return Err(Error::busy("historical execution is still live"));
                }
            }
        }

        fault::point(&self.root, "history_collecting", attempt.id)?;
        disk::collect_attempt(&self.root, attempt.id)?;
        for parent in [self.root.attempts(), self.root.join("jails/firecracker")] {
            let path = parent.join(attempt.id.to_string());
            match fs::remove_dir_all(&path) {
                Ok(()) => capsid_host::sync_directory(&parent)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    // A prior deletion may have crashed before syncing its parent.
                    if parent.exists() {
                        capsid_host::sync_directory(&parent)?;
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }

        record.cleanup = CleanupState::ResourcesRemoved;
        self.journal.put(&record)?;
        fault::point(&self.root, "history_files_removed", attempt.id)?;
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use capsid_model::{
        InstanceSpec, ObservedState, OperationKind, ProcessIdentity, RequestId, RuntimeMode,
    };
    use capsid_store::NewInstance;
    use capsid_worker_journal::HISTORY_CAPACITY;
    use capsid_vmm::{Drivers, Firecracker};

    use super::*;
    use capsid_supervisor as supervisor;

    type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;
    use crate::WorkerConfig;

    #[test]
    fn test_collection_requires_journal_proof_and_actual_process_death_and_preserves_current_files()
    -> Result {
        let directory = tempfile::tempdir()?;
        let state = directory.path().join("state");
        capsid_host::private_directory(&state)?;
        let root = state.as_path();
        let mut store =
            ControllerStore::open(&capsid_authority::Authority::isolated(&root.controller_db())?)?;
        let mut worker = Worker::open(WorkerConfig::new(
            root.to_owned(),
            RuntimeMode::DiagnosticUnjailed,
            Drivers {
                executable: "unused".into(),
                firecracker: Some(Firecracker {
                    firecracker: "unused".into(),
                    jailer: "unused".into(),
                }),
                docker: None,
            },
        ))?;
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"history", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/false"], "environment":{},
            "resources":capsid_model::Resources::default()
        }))?;
        let first = store
            .create_instance(NewInstance::new(RequestId::new(), spec))?
            .instance;
        for _ in 0..HISTORY_CAPACITY {
            let value = store.find_instance("history")?;
            store.observe_instance(
                value.id,
                value.attempt,
                ObservedState::Stopped { outcome: None },
            )?;
            store.request_operation(value.id, RequestId::new(), OperationKind::Start)?;
        }
        let attempt = store.list_history_candidates(None)?.remove(0);
        let path = root.attempt(attempt.id);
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
        worker.journal.put(&record)?;
        let mut snapshot = Snapshot {
            schema_version: versions::STATE_RECORD,
            attempt: attempt.id,
            host_boot_id: worker.boot.clone(),
            supervisor: capsid_host::process_identity(std::process::id())?,
            runtime: ProcessState::NotStarted,
            disk_claims: capsid_attempt::DiskClaimState::Unclaimed,
            observed: ObservedState::Stopped { outcome: None },
        };
        capsid_host::atomic_json(&path.status(), &snapshot)?;
        assert!(worker.collect_attempt(&mut store, &attempt).is_err());
        assert!(path.join("sentinel").exists());
        snapshot.supervisor = ProcessIdentity {
            pid: std::process::id(),
            start_ticks: 0,
        };
        let mut child = Command::new("sleep").arg("30").spawn()?;
        snapshot.runtime = ProcessState::Running {
            process: capsid_host::process_identity(child.id())?,
        };
        capsid_host::atomic_json(&path.status(), &snapshot)?;
        let blocked = worker.collect_attempt(&mut store, &attempt);
        child.kill()?;
        child.wait()?;
        assert!(blocked.is_err());
        let current = store.find_instance("history")?;
        let retained = root.attempt(current.attempt);
        fs::create_dir(&retained)?;
        fs::write(retained.join("sentinel"), "current")?;
        worker.collect_attempt(&mut store, &attempt)?;
        worker.collect_history(&mut store)?;
        assert!(!path.exists());
        assert_eq!(fs::read(retained.join("sentinel"))?, b"current");
        assert!(worker.journal.get(attempt.id)?.is_none());
        assert_eq!(store.find_instance("history")?.pruned_attempts, 1);
        Ok(())
    }
}
