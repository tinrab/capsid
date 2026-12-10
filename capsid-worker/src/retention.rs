use std::{fs, path::Path};

use capsid_attempt::{Snapshot, logs};
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic, units::MIB};
use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    Attempt, versions,
    worker::{CleanupState, WorkerRecord},
};
use rustix::fs::statvfs;

use crate::Worker;

pub(crate) const METADATA_HEADROOM: u64 = 16 * MIB;

// Checks that the file system of a database has room for another attempt's
// records.
pub fn admit_metadata(database: &Path) -> Result<()> {
    let space = statvfs(database)?;
    if space.f_bavail.saturating_mul(space.f_frsize) < METADATA_HEADROOM {
        return Err(Error::busy(
            "insufficient metadata disk headroom; free storage before starting another attempt",
        ));
    }
    Ok(())
}

impl Worker {
    // Removes the files of the attempts that the controller let go, one
    // blocked owner not holding back the others.
    pub fn collect_history(&mut self) -> Result<()> {
        for attempt in self
            .journal
            .list_execution_collections(self.history_cursor)?
        {
            self.history_cursor = Some(attempt.instance);
            if logs::awaits_export(&self.root, attempt.id)? {
                continue;
            }
            match self
                .collect_attempt_files(&attempt)
                .and_then(|record| Ok(self.journal.collected_execution(&record)?))
            {
                Ok(()) => {}
                Err(error) => {
                    diagnostic::error!("attempt history {}: {}", attempt.id, error.report());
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
            if snapshot.host_boot_id == self.boot
                && (snapshot.live(&self.boot)? || snapshot.runtime.is_live()?)
            {
                return Err(Error::busy("historical execution is still live"));
            }
        }

        fault::point(&self.root, "history_collecting", attempt.id)?;
        disk::collect_attempt(&self.root, attempt.id)?;
        for parent in [self.root.attempts(), self.root.firecracker_jails()] {
            let path = parent.join(attempt.id.to_string());
            match fs::remove_dir_all(&path).ignore_not_found()? {
                Some(()) => capsid_host::sync_directory(&parent)?,
                None => {
                    // A prior deletion may have crashed before syncing its parent.
                    if parent.exists() {
                        capsid_host::sync_directory(&parent)?;
                    }
                }
            }
        }

        record.cleanup = CleanupState::ResourcesRemoved;
        self.journal.put(&record)?;
        fault::point(&self.root, "history_files_removed", attempt.id)?;
        Ok(record)
    }
}
