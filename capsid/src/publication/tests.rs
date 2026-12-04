use std::{collections::BTreeMap, fs::OpenOptions, path::Path};

use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, InstanceId, RevisionId, WorkloadId,
    publication::{PublicationTarget, Route, SAMPLE_MAX_AGE_MS},
    time::BootTime,
    versions,
};

use super::{
    connection_sample, mirror, stopped,
    wire::{self, ConnectionMetrics, Snapshot},
};
use crate::testing::Result;

fn target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

#[test]
fn test_route_generations_reject_backwards_and_same_generation_target_changes() {
    let current = Route {
        version: versions::STATE_RECORD,
        generation: 4,
        targets: vec![target()],
    };
    assert!(current.follows(Some(&current)));
    assert!(
        !Route {
            generation: 3,
            ..current.clone()
        }
        .follows(Some(&current))
    );
    assert!(
        !Route {
            targets: Vec::new(),
            ..current.clone()
        }
        .follows(Some(&current))
    );
    assert!(
        Route {
            generation: 5,
            targets: Vec::new(),
            ..current.clone()
        }
        .follows(Some(&current))
    );
    assert!(
        !Route {
            version: versions::STATE_RECORD + 1,
            generation: 5,
            ..current.clone()
        }
        .follows(Some(&current))
    );
}

fn desired_route(root: &Path, id: WorkloadId, targets: Vec<PublicationTarget>) -> Result<()> {
    let old = wire::load_route(&root.publisher(id).route()).ok();
    if old.as_ref().is_some_and(|old| old.targets == targets) {
        return Ok(());
    }
    let route = Route {
        version: versions::STATE_RECORD,
        generation: old.map_or(0, |old| old.generation + 1),
        targets,
    };
    Ok(mirror(root, id, &route)?)
}

#[test]
fn test_connection_samples_require_fresh_complete_current_route_accounting() -> Result {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    capsid_host::private_directory(&root.path().publisher(id))?;
    desired_route(root.path(), id, vec![target()])?;
    let route = wire::load_route(&root.path().publisher(id).route())?;
    let now = BootTime {
        boot_id: capsid_host::boot_id()?,
        ms: 1_000,
    };
    let mut snapshot = Snapshot {
        http: None,
        metrics: Some(ConnectionMetrics {
            version: versions::STATE_RECORD,
            collected_at: now.clone(),
        }),
        version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: now.boot_id.clone(),
        process: capsid_host::process_identity(std::process::id())?,
        generation: route.generation,
        bound: true,
        targets: route.targets,
        connections: BTreeMap::new(),
        error: None,
    };
    let path = root.path().publisher(id).status();
    capsid_host::atomic_json(&path, &snapshot)?;
    assert!(
        connection_sample(root.path(), id, &now, &now)?
            .connections
            .is_empty()
    );
    assert!(connection_sample(root.path(), id, &now, &now.after(SAMPLE_MAX_AGE_MS + 1)).is_err());
    snapshot.metrics = None;
    capsid_host::atomic_json(&path, &snapshot)?;
    assert!(connection_sample(root.path(), id, &now, &now).is_err());
    snapshot.metrics = Some(ConnectionMetrics {
        version: versions::STATE_RECORD,
        collected_at: now.clone(),
    });
    capsid_host::atomic_json(&path, &snapshot)?;
    desired_route(root.path(), id, Vec::new())?;
    assert!(connection_sample(root.path(), id, &now, &now).is_err());
    Ok(())
}

#[test]
fn test_unpublished_bootstrap_lock_prevents_premature_removal() -> Result {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    capsid_host::private_directory(&root.path().publisher(id))?;
    let path = root.path().publisher(id).lock();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    lock.lock()?;
    assert!(!stopped(root.path(), id)?);
    drop(lock);
    assert!(stopped(root.path(), id)?);
    Ok(())
}
