use std::{collections::BTreeMap, fs::OpenOptions, process};

use capsid_core::{files, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, RevisionId, WorkloadId,
    publication::{PublicationTarget, Route, SAMPLE_MAX_AGE_MS},
    time::BootTime,
    versions,
};

use crate::{ConnectionMetrics, PublisherState, Snapshot, connection_sample, load_route};

fn target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

fn desired_route(root: &StateRoot, id: WorkloadId, targets: Vec<PublicationTarget>) -> Result<()> {
    let old = load_route(&root.publisher(id).route()).ok();
    if old.as_ref().is_some_and(|old| old.targets == targets) {
        return Ok(());
    }
    let route = Route {
        version: versions::STATE_RECORD,
        generation: old.map_or(0, |old| old.generation + 1),
        targets,
        split: None,
    };
    Ok(PublisherState::new(root, id).mirror(&route)?)
}

#[test]
fn test_connection_samples_require_fresh_complete_current_route_accounting() -> Result {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    files::private_directory(&StateRoot::new(root.path()).publisher(id))?;
    desired_route(&StateRoot::new(root.path()), id, vec![target()])?;
    let route = load_route(&StateRoot::new(root.path()).publisher(id).route())?;
    let boot = BootTime {
        boot_id: capsid_host::boot_id()?,
        ms: 1_000,
    };
    let mut snapshot = Snapshot {
        http: None,
        metrics: Some(ConnectionMetrics {
            schema_version: versions::STATE_RECORD,
            collected_at: boot.clone(),
        }),
        schema_version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: boot.boot_id.clone(),
        process: capsid_host::process_identity(process::id())?,
        generation: route.generation,
        bound: true,
        targets: route.targets,
        connections: BTreeMap::new(),
        error: None,
    };
    let path = StateRoot::new(root.path()).publisher(id).status();
    capsid_host::atomic_json(&path, &snapshot)?;
    assert!(
        connection_sample(&StateRoot::new(root.path()), id, &boot, &boot)?
            .connections
            .is_empty()
    );
    assert!(
        connection_sample(
            &StateRoot::new(root.path()),
            id,
            &boot,
            &boot.after(SAMPLE_MAX_AGE_MS + 1)
        )
        .is_err()
    );
    snapshot.metrics = None;
    capsid_host::atomic_json(&path, &snapshot)?;
    assert!(connection_sample(&StateRoot::new(root.path()), id, &boot, &boot).is_err());
    snapshot.metrics = Some(ConnectionMetrics {
        schema_version: versions::STATE_RECORD,
        collected_at: boot.clone(),
    });
    capsid_host::atomic_json(&path, &snapshot)?;
    desired_route(&StateRoot::new(root.path()), id, Vec::new())?;
    assert!(connection_sample(&StateRoot::new(root.path()), id, &boot, &boot).is_err());
    Ok(())
}

#[test]
fn test_unpublished_bootstrap_lock_prevents_premature_removal() -> Result {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    files::private_directory(&StateRoot::new(root.path()).publisher(id))?;
    let path = StateRoot::new(root.path()).publisher(id).lock();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    lock.lock()?;
    let root = StateRoot::new(root.path());
    let state = PublisherState::new(&root, id);
    assert!(!state.stopped()?);
    drop(lock);
    assert!(state.stopped()?);
    Ok(())
}
