use std::{
    collections::HashMap,
    path::PathBuf,
    process::{Child, Stdio},
    time::{Duration, Instant},
};

use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceId, WorkloadId,
    publication::{Publication, PublicationTarget},
    workload::{Lifecycle, Placement, Replica, Revision, State, UpdateStatus, Workload},
};
use capsid_proxy::routes;
use capsid_publication::{self as publication, PublisherState};
use capsid_store::ControllerStore;
use capsid_task::{Invocation, Task};

const RETRY_INTERVAL: Duration = Duration::from_secs(1);

// Reconciles each workload's declared publications with a publisher process and its route.
pub struct Publishers {
    root: StateRoot,
    capsid: PathBuf,
    children: Vec<Child>,
    retries: HashMap<WorkloadId, Instant>,
}

impl Publishers {
    pub fn open(root: &StateRoot, capsid: PathBuf) -> Result<Self> {
        publication::create_root(root)?;
        Ok(Self {
            root: root.clone(),
            capsid,
            children: Vec::new(),
            retries: HashMap::new(),
        })
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let workloads = context.store.list_workloads()?;
        self.retries
            .retain(|id, _| workloads.iter().any(|w| w.id == *id));
        for workload in workloads {
            if !workload.managed_publications() {
                continue;
            }

            let revision = context.store.find_workload_revision(workload.revision)?;
            if !publishes(&workload, &revision) {
                continue;
            }

            if let Err(error) = self.publish(context.store, &workload, &revision) {
                diagnostic::error!("service publisher {}: {}", workload.id, error.report());
            }
        }
        Ok(())
    }

    pub fn withdraw(&mut self) -> Result<()> {
        publication::withdraw_all(&self.root)
    }

    fn publish(
        &mut self,
        store: &mut ControllerStore,
        workload: &Workload,
        revision: &Revision,
    ) -> Result<()> {
        let state = PublisherState::new(&self.root, workload.id);
        state.create_directory()?;
        if matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed) {
            state.request_stop()?;
            capsid_proxy::ingress::retain(&self.root, workload.id, &[])?;
            return Ok(());
        }

        state.clear_stop()?;
        let http = revision.spec.http.as_ref();
        state.configure(&revision.spec.launch.published_ports, http)?;
        if http.is_some() {
            let control = store.get_autoscale(workload.id)?;
            state.write_http_policy(
                control.as_ref().map_or(0, |control| control.generation),
                workload.desired_replicas > 0
                    || control
                        .as_ref()
                        .is_some_and(|control| control.mode.is_active()),
            )?;
        }

        let ready = self.ready_targets(store, workload, revision)?;
        self.ensure_publisher(workload.id)?;
        let split = workload
            .update_status
            .as_ref()
            .and_then(UpdateStatus::split);
        let route = store.publish_route(workload.id, ready.clone(), split)?;
        PublisherState::new(&self.root, workload.id).mirror(&route)?;
        capsid_proxy::ingress::retain(&self.root, workload.id, &ready)?;
        Ok(())
    }

    fn ready_targets(
        &self,
        store: &ControllerStore,
        workload: &Workload,
        revision: &Revision,
    ) -> Result<Vec<PublicationTarget>> {
        let nodes = if matches!(revision.spec.placement, Placement::Cluster(_)) {
            placement_candidates(&self.root, store)?
        } else {
            Vec::new()
        };
        let mut ready = Vec::new();
        for replica in &workload.replicas {
            if !matches!(replica.state, State::Bound { .. }) {
                continue;
            }

            let Some(target) = serving_target(store, replica)? else {
                continue;
            };
            let instance = store.find_instance(target.instance)?;
            if let Some(node) = instance.worker {
                let Some(ingress) = nodes
                    .iter()
                    .find(|candidate| candidate.node == node && candidate.report.serves_ingress())
                    .and_then(|candidate| candidate.report.ingress)
                else {
                    continue;
                };
                capsid_proxy::ingress::prepare(
                    &self.root,
                    workload.id,
                    &target,
                    node,
                    ingress,
                    &instance.spec.published_ports,
                )?;
            }

            ready.push(target);
        }
        Ok(ready)
    }

    fn ensure_publisher(&mut self, workload: WorkloadId) -> Result<()> {
        if PublisherState::new(&self.root, workload).running()?
            || self
                .retries
                .get(&workload)
                .is_some_and(|last| last.elapsed() < RETRY_INTERVAL)
        {
            return Ok(());
        }

        self.children.push(
            Invocation::new(&self.root, Task::PublishService { workload })
                .command(&self.capsid)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?,
        );
        self.retries.insert(workload, Instant::now());
        Ok(())
    }
}

// Whether the workload has a publisher: it manages its publications and the
// revision declares ports.
pub fn publishes(workload: &Workload, revision: &Revision) -> bool {
    workload.managed_publications() && !revision.spec.launch.published_ports.is_empty()
}

fn serving_target(store: &ControllerStore, replica: &Replica) -> Result<Option<PublicationTarget>> {
    Ok(store
        .get_creation(replica.run_request)?
        .and_then(|creation| {
            let instance = creation.instance;
            instance.serves_traffic().then_some(PublicationTarget {
                revision: replica.revision,
                instance: instance.id,
                attempt: instance.attempt,
            })
        }))
}

// The local publisher's state merged with the cluster proxies that serve the workload.
pub fn inspect(root: &StateRoot, store: &ControllerStore, id: WorkloadId) -> Result<Publication> {
    let mut publication = PublisherState::new(root, id).inspect()?;
    routes::merge(root, store, id, &mut publication)?;
    Ok(publication)
}

pub fn stopped(root: &StateRoot, store: &ControllerStore, id: WorkloadId) -> Result<bool> {
    Ok(PublisherState::new(root, id).stopped()? && routes::stopped(root, store, id)?)
}

pub fn acknowledged(
    root: &StateRoot,
    store: &ControllerStore,
    id: WorkloadId,
) -> Result<Option<Publication>> {
    let Some(route) = PublisherState::new(root, id).read_route()? else {
        return Ok(None);
    };
    let publication = inspect(root, store, id)?;
    Ok((publication.bound
        && publication.error.is_none()
        && publication.generation == Some(route.generation)
        && publication.targets == route.targets)
        .then_some(publication))
}

pub fn withdrawn(
    root: &StateRoot,
    store: &ControllerStore,
    id: WorkloadId,
    instances: &[InstanceId],
) -> Result<Option<Publication>> {
    let Some(route) = PublisherState::new(root, id).read_route()? else {
        return Ok(None);
    };
    // A late bootstrap must also load a route that excludes these instances.
    if route
        .targets
        .iter()
        .any(|target| instances.contains(&target.instance))
    {
        return Ok(None);
    }

    let publication = inspect(root, store, id)?;
    if publication.process.is_some() {
        return Ok((publication.generation == Some(route.generation)
            && publication.targets == route.targets)
            .then_some(publication));
    }
    Ok(stopped(root, store, id)?.then_some(publication))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs::OpenOptions, io};

    use capsid_core::{files, testing::Result};
    use capsid_host::StateRoot;
    use capsid_model::{AttemptId, RevisionId, publication::Route, versions};
    use capsid_publication::{Snapshot, load_route};

    use super::*;

    fn target() -> PublicationTarget {
        PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }

    fn desired_route(
        root: &StateRoot,
        id: WorkloadId,
        targets: Vec<PublicationTarget>,
    ) -> Result<()> {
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
    fn test_acknowledgement_requires_current_generation_complete_membership_and_no_error() -> Result
    {
        let root = tempfile::tempdir()?;
        let store = capsid_store::testing::store()?;
        let id = WorkloadId::new();
        files::private_directory(&StateRoot::new(root.path()).publisher(id))?;
        desired_route(&StateRoot::new(root.path()), id, vec![target(), target()])?;
        let route = load_route(&StateRoot::new(root.path()).publisher(id).route())?;
        let snapshot = Snapshot {
            http: None,
            metrics: None,
            schema_version: versions::STATE_RECORD,
            workload: id,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(std::process::id())?,
            generation: route.generation,
            bound: true,
            targets: route.targets.clone(),
            connections: BTreeMap::new(),
            error: None,
        };
        let path = StateRoot::new(root.path()).publisher(id).status();
        capsid_host::atomic_json(&path, &snapshot)?;
        assert!(acknowledged(&StateRoot::new(root.path()), &store, id)?.is_some());
        capsid_host::atomic_json(
            &path,
            &Snapshot {
                targets: vec![snapshot.targets[0].clone()],
                ..snapshot.clone()
            },
        )?;
        assert!(acknowledged(&StateRoot::new(root.path()), &store, id)?.is_none());
        capsid_host::atomic_json(
            &path,
            &Snapshot {
                generation: snapshot.generation + 1,
                ..snapshot.clone()
            },
        )?;
        assert!(acknowledged(&StateRoot::new(root.path()), &store, id)?.is_none());
        capsid_host::atomic_json(
            &path,
            &Snapshot {
                error: Some("route resolution failed".into()),
                ..snapshot
            },
        )?;
        assert!(acknowledged(&StateRoot::new(root.path()), &store, id)?.is_none());
        Ok(())
    }

    #[test]
    fn test_withdrawal_can_acknowledge_an_unbound_recovering_publisher() -> Result {
        let root = tempfile::tempdir()?;
        let store = capsid_store::testing::store()?;
        let id = WorkloadId::new();
        let removed = target();
        files::private_directory(&StateRoot::new(root.path()).publisher(id))?;
        desired_route(&StateRoot::new(root.path()), id, Vec::new())?;
        let route = load_route(&StateRoot::new(root.path()).publisher(id).route())?;
        let path = StateRoot::new(root.path()).publisher(id).status();
        let snapshot = Snapshot {
            http: None,
            metrics: None,
            schema_version: versions::STATE_RECORD,
            workload: id,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(std::process::id())?,
            generation: route.generation,
            bound: false,
            targets: Vec::new(),
            connections: BTreeMap::from([(removed.attempt, 2)]),
            error: Some("listener bind failed".into()),
        };
        capsid_host::atomic_json(&path, &snapshot)?;
        assert_eq!(
            withdrawn(
                &StateRoot::new(root.path()),
                &store,
                id,
                &[removed.instance]
            )?
            .ok_or_else(|| io::Error::other("missing withdrawal"))?
            .connections
            .get(&removed.attempt),
            Some(&2)
        );
        assert!(acknowledged(&StateRoot::new(root.path()), &store, id)?.is_none());
        desired_route(&StateRoot::new(root.path()), id, vec![removed.clone()])?;
        assert!(
            withdrawn(
                &StateRoot::new(root.path()),
                &store,
                id,
                &[removed.instance]
            )?
            .is_none()
        );
        Ok(())
    }

    #[test]
    fn test_dead_publisher_withdrawal_requires_a_safe_route_and_no_unpublished_owner() -> Result {
        let root = tempfile::tempdir()?;
        let store = capsid_store::testing::store()?;
        let id = WorkloadId::new();
        let removed = target();
        files::private_directory(&StateRoot::new(root.path()).publisher(id))?;
        desired_route(&StateRoot::new(root.path()), id, vec![removed.clone()])?;
        assert!(
            withdrawn(
                &StateRoot::new(root.path()),
                &store,
                id,
                &[removed.instance]
            )?
            .is_none()
        );
        desired_route(&StateRoot::new(root.path()), id, Vec::new())?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(StateRoot::new(root.path()).publisher(id).lock())?;
        lock.lock()?;
        assert!(
            withdrawn(
                &StateRoot::new(root.path()),
                &store,
                id,
                &[removed.instance]
            )?
            .is_none()
        );
        drop(lock);
        assert!(
            withdrawn(
                &StateRoot::new(root.path()),
                &store,
                id,
                &[removed.instance]
            )?
            .is_some()
        );
        Ok(())
    }
}
