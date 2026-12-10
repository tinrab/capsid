use std::{collections::BTreeMap, fs::OpenOptions, process};

use capsid_core::{files, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, RevisionId, WorkloadId,
    publication::{PublicationTarget, Route, SAMPLE_MAX_AGE_MS},
    time::UnixMillis,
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
fn test_a_sample_comes_from_a_publisher_that_serves_and_counted_lately() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let id = WorkloadId::new();
    files::private_directory(&state.publisher(id))?;
    desired_route(&state, id, vec![target()])?;
    let route = load_route(&state.publisher(id).route())?;
    let now = UnixMillis::from_ms(1_000);
    let snapshot = Snapshot {
        http: None,
        metrics: Some(ConnectionMetrics {
            schema_version: versions::STATE_RECORD,
            collected_at: now,
        }),
        schema_version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: capsid_host::boot_id()?,
        process: capsid_host::process_identity(process::id())?,
        generation: route.generation,
        bound: true,
        targets: route.targets,
        admission: 1,
        waiting: 0,
        connections: BTreeMap::new(),
        error: None,
    };
    let path = state.publisher(id).status();
    capsid_host::atomic_json(&path, &snapshot)?;
    let sampled = |now| connection_sample(&state, id, now).map(|sample| sample.is_some());
    assert!(sampled(now)?);
    assert!(!sampled(now.after(SAMPLE_MAX_AGE_MS))?);
    assert!(!sampled(UnixMillis::from_ms(999))?);
    let healthy = snapshot.clone();
    for broken in [
        Snapshot {
            metrics: None,
            ..healthy.clone()
        },
        Snapshot {
            bound: false,
            ..healthy.clone()
        },
        Snapshot {
            error: Some("no route".into()),
            ..healthy
        },
    ] {
        capsid_host::atomic_json(&path, &broken)?;
        assert!(!sampled(now)?);
    }
    Ok(())
}

#[test]
fn test_unpublished_bootstrap_lock_prevents_premature_removal() -> Result {
    let root = tempfile::tempdir()?;
    let state_root = StateRoot::new(root.path());
    let id = WorkloadId::new();
    files::private_directory(&state_root.publisher(id))?;
    let path = state_root.publisher(id).lock();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    lock.lock()?;
    let root = state_root.clone();
    let state = PublisherState::new(&root, id);
    assert!(!state.stopped()?);
    drop(lock);
    assert!(state.stopped()?);
    Ok(())
}
