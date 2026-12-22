use std::{collections::BTreeMap, fs::OpenOptions, io, process};

use capsid_core::{files, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, RevisionId, publication::Route, versions};
use capsid_publication::{Snapshot, load_route};
use capsid_store::testing;

use super::*;

fn target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

fn desired_route(root: &StateRoot, id: WorkloadId, targets: Vec<PublicationTarget>) -> Result<()> {
    let state = PublisherState::new(root, id);
    let old = state.read_route().ok().flatten();
    if old.as_ref().is_some_and(|old| old.targets == targets) {
        return Ok(());
    }
    let route = Route {
        version: versions::STATE_RECORD,
        generation: old.map_or(0, |old| old.generation + 1),
        targets,
        split: None,
    };
    Ok(state.mirror(&route)?)
}

#[test]
fn test_acknowledgement_requires_current_generation_complete_membership_and_no_error() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let store = testing::store()?;
    let id = WorkloadId::new();
    files::private_directory(&state.publisher(id))?;
    desired_route(&state, id, vec![target(), target()])?;
    let route = load_route(&state.publisher(id).route())?;
    let snapshot = Snapshot {
        metrics: None,
        schema_version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: capsid_host::boot_id()?,
        process: capsid_host::process_identity(process::id())?,
        generation: route.generation,
        bound: true,
        targets: route.targets.clone(),
        admission: 0,
        waiting: 0,
        connections: BTreeMap::new(),
        error: None,
    };
    let path = state.publisher(id).status();
    capsid_host::atomic_json(&path, &snapshot)?;
    assert!(acknowledged(&state, &store, id)?.is_some());
    capsid_host::atomic_json(
        &path,
        &Snapshot {
            targets: vec![snapshot.targets[0].clone()],
            ..snapshot.clone()
        },
    )?;
    assert!(acknowledged(&state, &store, id)?.is_none());
    capsid_host::atomic_json(
        &path,
        &Snapshot {
            generation: snapshot.generation + 1,
            ..snapshot.clone()
        },
    )?;
    assert!(acknowledged(&state, &store, id)?.is_none());
    capsid_host::atomic_json(
        &path,
        &Snapshot {
            error: Some("route resolution failed".into()),
            ..snapshot
        },
    )?;
    assert!(acknowledged(&state, &store, id)?.is_none());
    Ok(())
}

#[test]
fn test_withdrawal_can_acknowledge_an_unbound_recovering_publisher() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let store = testing::store()?;
    let id = WorkloadId::new();
    let removed = target();
    files::private_directory(&state.publisher(id))?;
    desired_route(&state, id, Vec::new())?;
    let route = load_route(&state.publisher(id).route())?;
    let path = state.publisher(id).status();
    let snapshot = Snapshot {
        metrics: None,
        schema_version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: capsid_host::boot_id()?,
        process: capsid_host::process_identity(process::id())?,
        generation: route.generation,
        bound: false,
        targets: Vec::new(),
        admission: 0,
        waiting: 0,
        connections: BTreeMap::from([(removed.attempt, 2)]),
        error: Some("listener bind failed".into()),
    };
    capsid_host::atomic_json(&path, &snapshot)?;
    assert_eq!(
        withdrawn(&state, &store, id, &[removed.instance])?
            .ok_or_else(|| io::Error::other("missing withdrawal"))?
            .connections
            .get(&removed.attempt),
        Some(&2)
    );
    assert!(acknowledged(&state, &store, id)?.is_none());
    desired_route(&state, id, vec![removed.clone()])?;
    assert!(withdrawn(&state, &store, id, &[removed.instance])?.is_none());
    Ok(())
}

#[test]
fn test_dead_publisher_withdrawal_requires_a_safe_route_and_no_unpublished_owner() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let store = testing::store()?;
    let id = WorkloadId::new();
    let removed = target();
    files::private_directory(&state.publisher(id))?;
    desired_route(&state, id, vec![removed.clone()])?;
    assert!(withdrawn(&state, &store, id, &[removed.instance])?.is_none());
    desired_route(&state, id, Vec::new())?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(state.publisher(id).lock())?;
    lock.lock()?;
    assert!(withdrawn(&state, &store, id, &[removed.instance])?.is_none());
    drop(lock);
    assert!(withdrawn(&state, &store, id, &[removed.instance])?.is_some());
    Ok(())
}
