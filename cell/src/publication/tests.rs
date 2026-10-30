use super::*;
use crate::domain::{AttemptId, InstanceId, RevisionId};

fn target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

#[test]
fn route_generations_reject_backwards_and_same_generation_target_changes() {
    let current = Route {
        version: versions::STATE,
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
            version: versions::STATE + 1,
            generation: 5,
            ..current.clone()
        }
        .follows(Some(&current))
    );
}

/// Publish `targets` as the next route, as the leader's store does.
fn desired_route(root: &Path, id: WorkloadId, targets: Vec<PublicationTarget>) -> io::Result<()> {
    let old = Route::read(&directory(root, id).join("route.json")).ok();
    if old.as_ref().is_some_and(|old| old.targets == targets) {
        return Ok(());
    }
    let route = Route {
        version: versions::STATE,
        generation: old.map_or(0, |old| old.generation + 1),
        targets,
    };
    mirror(root, id, &route)
}

#[test]
fn test_connection_samples_require_fresh_complete_current_route_accounting() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    supervisor::private_directory(&directory(root.path(), id))?;
    desired_route(root.path(), id, vec![target()])?;
    let route = Route::read(&directory(root.path(), id).join("route.json"))?;
    let now = BootTime {
        boot_id: host::boot_id()?,
        millis: 1_000,
    };
    let mut snapshot = Snapshot {
        http: None,
        metrics: Some(wire::ConnectionMetrics {
            version: versions::STATE,
            collected_at: now.clone(),
        }),
        version: versions::STATE,
        workload: id,
        host_boot_id: now.boot_id.clone(),
        process: host::process_identity(std::process::id())?,
        generation: route.generation,
        bound: true,
        targets: route.targets,
        connections: BTreeMap::new(),
        error: None,
    };
    let path = directory(root.path(), id).join("status.json");
    host::atomic_json(&path, &snapshot)?;
    assert!(
        connection_sample(root.path(), id, &now, &now)?
            .connections
            .is_empty()
    );
    assert!(connection_sample(root.path(), id, &now, &now.after(SAMPLE_MAX_AGE_MS + 1)).is_err());
    snapshot.metrics = None;
    host::atomic_json(&path, &snapshot)?;
    assert!(connection_sample(root.path(), id, &now, &now).is_err());
    snapshot.metrics = Some(wire::ConnectionMetrics {
        version: versions::STATE,
        collected_at: now.clone(),
    });
    host::atomic_json(&path, &snapshot)?;
    desired_route(root.path(), id, Vec::new())?;
    assert!(connection_sample(root.path(), id, &now, &now).is_err());
    Ok(())
}

#[test]
fn acknowledgement_requires_current_generation_complete_membership_and_no_error() -> io::Result<()>
{
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    supervisor::private_directory(&directory(root.path(), id))?;
    desired_route(root.path(), id, vec![target(), target()])?;
    let route = Route::read(&directory(root.path(), id).join("route.json"))?;
    let snapshot = Snapshot {
        http: None,
        metrics: None,
        version: versions::STATE,
        workload: id,
        host_boot_id: host::boot_id()?,
        process: host::process_identity(std::process::id())?,
        generation: route.generation,
        bound: true,
        targets: route.targets.clone(),
        connections: BTreeMap::new(),
        error: None,
    };
    let path = directory(root.path(), id).join("status.json");
    host::atomic_json(&path, &snapshot)?;
    assert!(acknowledged(root.path(), id)?.is_some());
    host::atomic_json(
        &path,
        &Snapshot {
            targets: vec![snapshot.targets[0].clone()],
            ..snapshot.clone()
        },
    )?;
    assert!(acknowledged(root.path(), id)?.is_none());
    host::atomic_json(
        &path,
        &Snapshot {
            generation: snapshot.generation + 1,
            ..snapshot.clone()
        },
    )?;
    assert!(acknowledged(root.path(), id)?.is_none());
    host::atomic_json(
        &path,
        &Snapshot {
            error: Some("route resolution failed".into()),
            ..snapshot
        },
    )?;
    assert!(acknowledged(root.path(), id)?.is_none());
    Ok(())
}

#[test]
fn withdrawal_can_acknowledge_an_unbound_recovering_publisher() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    let removed = target();
    supervisor::private_directory(&directory(root.path(), id))?;
    desired_route(root.path(), id, Vec::new())?;
    let route = Route::read(&directory(root.path(), id).join("route.json"))?;
    let path = directory(root.path(), id).join("status.json");
    let snapshot = Snapshot {
        http: None,
        metrics: None,
        version: versions::STATE,
        workload: id,
        host_boot_id: host::boot_id()?,
        process: host::process_identity(std::process::id())?,
        generation: route.generation,
        bound: false,
        targets: Vec::new(),
        connections: BTreeMap::from([(removed.attempt, 2)]),
        error: Some("listener bind failed".into()),
    };
    host::atomic_json(&path, &snapshot)?;
    assert_eq!(
        withdrawn(root.path(), id, &[removed.instance])?
            .ok_or_else(|| io::Error::other("missing withdrawal"))?
            .connections
            .get(&removed.attempt),
        Some(&2)
    );
    assert!(acknowledged(root.path(), id)?.is_none());
    desired_route(root.path(), id, vec![removed.clone()])?;
    assert!(withdrawn(root.path(), id, &[removed.instance])?.is_none());
    Ok(())
}

#[test]
fn dead_publisher_withdrawal_requires_a_safe_route_and_no_unpublished_owner() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    let removed = target();
    supervisor::private_directory(&directory(root.path(), id))?;
    desired_route(root.path(), id, vec![removed.clone()])?;
    assert!(withdrawn(root.path(), id, &[removed.instance])?.is_none());
    desired_route(root.path(), id, Vec::new())?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(directory(root.path(), id).join("serve.lock"))?;
    lock.lock()?;
    assert!(withdrawn(root.path(), id, &[removed.instance])?.is_none());
    drop(lock);
    assert!(withdrawn(root.path(), id, &[removed.instance])?.is_some());
    Ok(())
}

#[test]
fn unpublished_bootstrap_lock_prevents_premature_removal() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let id = WorkloadId::new();
    supervisor::private_directory(&directory(root.path(), id))?;
    let path = directory(root.path(), id).join("serve.lock");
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
