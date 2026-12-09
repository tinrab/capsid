use std::{collections::HashMap, fs};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId,
    worker::{CleanupState, WorkerRecord},
};
use capsid_store::OfflineDatabase;
use capsid_worker_journal::offline_attempts;

fn controller_attempts(root: &StateRoot) -> Result<HashMap<AttemptId, InstanceId>> {
    let controller = OfflineDatabase::open(&root.controller_db())?;
    let history = controller.attempt_history()?;
    let instances = controller.instances()?;
    let mut attempts: HashMap<_, _> = history
        .into_iter()
        .map(|attempt| (attempt.id, attempt.instance))
        .collect();
    for instance in instances {
        if let Some(previous) = attempts.insert(instance.attempt, instance.id)
            && previous != instance.id
        {
            return Err(Error::internal(
                "attempt history and current instance ownership disagree",
            ));
        }
    }
    Ok(attempts)
}

pub fn check_worker_history(root: &StateRoot) -> Result<()> {
    if fs::symlink_metadata(root.worker_db())
        .ignore_not_found()?
        .is_none()
    {
        return Ok(());
    }

    let (workers, attempts) = worker_attempts(root)?;
    if let Some(worker) = workers
        .iter()
        .find(|worker| unrecognized(worker, &attempts))
    {
        return Err(Error::internal(format!(
            "unrecognized worker attempt {} for instance {}; inspect recovery ownership before starting the node",
            worker.attempt, worker.instance
        )));
    }
    Ok(())
}

// The worker's attempts and the controller's record of which instance owns
// each attempt.
pub(crate) fn worker_attempts(
    root: &StateRoot,
) -> Result<(Vec<WorkerRecord>, HashMap<AttemptId, InstanceId>)> {
    let attempts = controller_attempts(root)?;
    let workers = offline_attempts(&root.worker_db())?;
    Ok((workers, attempts))
}

// An attempt still holding resources that the controller does not know.
pub(crate) fn unrecognized(
    worker: &WorkerRecord,
    attempts: &HashMap<AttemptId, InstanceId>,
) -> bool {
    worker.cleanup != CleanupState::ResourcesRemoved
        && attempts.get(&worker.attempt) != Some(&worker.instance)
}
