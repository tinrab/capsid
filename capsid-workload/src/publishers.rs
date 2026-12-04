use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    process::{Child, Stdio},
    time::{Duration, Instant},
};

use capsid_host::diagnostic;
use capsid_model::{
    InstanceId, WorkloadId,
    publication::{Publication, PublicationTarget},
    workload::{Lifecycle, Placement, Replica, Revision, State, Workload},
};
use capsid_protocol::ErrorReport;
use capsid_store::ControllerStore;

use capsid_controller::Context;
use capsid_error::Result;
use capsid_proxy::routes;
use capsid_publication as publication;
use capsid_task::{Invocation, Task};

const RETRY_INTERVAL: Duration = Duration::from_secs(1);

// Reconciles each workload's declared publications with a publisher process and its route.
pub struct Publishers {
    root: PathBuf,
    capsid: PathBuf,
    children: Vec<Child>,
    retries: HashMap<WorkloadId, Instant>,
}

impl Publishers {
    pub fn open(root: &Path, capsid: PathBuf) -> Result<Self> {
        publication::open_root(root)?;
        Ok(Self {
            root: root.into(),
            capsid,
            children: Vec::new(),
            retries: HashMap::new(),
        })
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        let store = &mut *context.store;
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let workloads = store.list_workloads()?;
        self.retries
            .retain(|id, _| workloads.iter().any(|w| w.id == *id));
        for workload in workloads {
            if !workload.managed_publications() {
                continue;
            }

            let revision = store.find_workload_revision(workload.revision)?;
            if revision.spec.launch.published_ports.is_empty() {
                continue;
            }

            if let Err(error) = self.publish(store, &workload, &revision) {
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
        publication::open_directory(&self.root, workload.id)?;
        if matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed) {
            publication::request_stop(&self.root, workload.id)?;
            capsid_proxy::ingress::retain(&self.root, workload.id, &[])?;
            return Ok(());
        }

        publication::clear_stop(&self.root, workload.id)?;
        let http = revision.spec.http.as_ref();
        publication::configure(
            &self.root,
            workload.id,
            &revision.spec.launch.published_ports,
            http,
        )?;
        if http.is_some() {
            let control = store.get_autoscale(workload.id)?;
            publication::write_http_policy(
                &self.root,
                workload.id,
                control.as_ref().map_or(0, |control| control.generation),
                workload.desired_replicas > 0
                    || control
                        .as_ref()
                        .is_some_and(|control| control.mode.is_active()),
            )?;
        }

        let ready = self.ready_targets(store, workload, revision)?;
        self.ensure_publisher(workload.id)?;
        let route = store.publish_route(workload.id, ready.clone())?;
        publication::mirror(&self.root, workload.id, &route)?;
        capsid_proxy::ingress::retain(&self.root, workload.id, &ready)?;
        Ok(())
    }

    fn ready_targets(
        &self,
        store: &ControllerStore,
        workload: &Workload,
        revision: &Revision,
    ) -> Result<Vec<PublicationTarget>> {
        let nodes = if matches!(revision.spec.placement, Placement::Cluster { .. }) {
            capsid_cluster_registry::placement::placement_candidates(
                store,
                &self.root,
                &Default::default(),
            )?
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
        if publication::running(&self.root, workload)?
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
pub fn inspect(store: &ControllerStore, root: &Path, id: WorkloadId) -> Result<Publication> {
    let mut publication = publication::inspect(root, id)?;
    routes::merge(store, root, id, &mut publication)?;
    Ok(publication)
}

pub fn stopped(store: &ControllerStore, root: &Path, id: WorkloadId) -> Result<bool> {
    Ok(publication::stopped(root, id)? && routes::stopped(store, root, id)?)
}

pub fn acknowledged(
    store: &ControllerStore,
    root: &Path,
    id: WorkloadId,
) -> Result<Option<Publication>> {
    let Some(route) = publication::read_route(root, id)? else {
        return Ok(None);
    };
    let publication = inspect(store, root, id)?;
    Ok((publication.bound
        && publication.error.is_none()
        && publication.generation == Some(route.generation)
        && publication.targets == route.targets)
        .then_some(publication))
}

pub fn withdrawn(
    store: &ControllerStore,
    root: &Path,
    id: WorkloadId,
    instances: &[InstanceId],
) -> Result<Option<Publication>> {
    let Some(route) = publication::read_route(root, id)? else {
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

    let publication = inspect(store, root, id)?;
    if publication.process.is_some() {
        return Ok((publication.generation == Some(route.generation)
            && publication.targets == route.targets)
            .then_some(publication));
    }
    Ok(stopped(store, root, id)?.then_some(publication))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs::OpenOptions, io};

    use capsid_host::StateLayout;
    use capsid_model::{AttemptId, RevisionId, publication::Route, versions};
    use capsid_publication::wire::{Snapshot, load_route};

    use super::*;

    type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    fn target() -> PublicationTarget {
        PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }

    fn desired_route(root: &Path, id: WorkloadId, targets: Vec<PublicationTarget>) -> Result<()> {
        let old = publication::read_route(root, id).ok().flatten();
        if old.as_ref().is_some_and(|old| old.targets == targets) {
            return Ok(());
        }
        let route = Route {
            version: versions::STATE_RECORD,
            generation: old.map_or(0, |old| old.generation + 1),
            targets,
        };
        Ok(publication::mirror(root, id, &route)?)
    }

    #[test]
    fn test_acknowledgement_requires_current_generation_complete_membership_and_no_error() -> Result
    {
        let root = tempfile::tempdir()?;
        let store = capsid_store::testing::store()?;
        let id = WorkloadId::new();
        capsid_host::private_directory(&root.path().publisher(id))?;
        desired_route(root.path(), id, vec![target(), target()])?;
        let route = load_route(&root.path().publisher(id).route())?;
        let snapshot = Snapshot {
            http: None,
            metrics: None,
            version: versions::STATE_RECORD,
            workload: id,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(std::process::id())?,
            generation: route.generation,
            bound: true,
            targets: route.targets.clone(),
            connections: BTreeMap::new(),
            error: None,
        };
        let path = root.path().publisher(id).status();
        capsid_host::atomic_json(&path, &snapshot)?;
        assert!(acknowledged(&store, root.path(), id)?.is_some());
        capsid_host::atomic_json(
            &path,
            &Snapshot {
                targets: vec![snapshot.targets[0].clone()],
                ..snapshot.clone()
            },
        )?;
        assert!(acknowledged(&store, root.path(), id)?.is_none());
        capsid_host::atomic_json(
            &path,
            &Snapshot {
                generation: snapshot.generation + 1,
                ..snapshot.clone()
            },
        )?;
        assert!(acknowledged(&store, root.path(), id)?.is_none());
        capsid_host::atomic_json(
            &path,
            &Snapshot {
                error: Some("route resolution failed".into()),
                ..snapshot
            },
        )?;
        assert!(acknowledged(&store, root.path(), id)?.is_none());
        Ok(())
    }

    #[test]
    fn test_withdrawal_can_acknowledge_an_unbound_recovering_publisher() -> Result {
        let root = tempfile::tempdir()?;
        let store = capsid_store::testing::store()?;
        let id = WorkloadId::new();
        let removed = target();
        capsid_host::private_directory(&root.path().publisher(id))?;
        desired_route(root.path(), id, Vec::new())?;
        let route = load_route(&root.path().publisher(id).route())?;
        let path = root.path().publisher(id).status();
        let snapshot = Snapshot {
            http: None,
            metrics: None,
            version: versions::STATE_RECORD,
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
            withdrawn(&store, root.path(), id, &[removed.instance])?
                .ok_or_else(|| io::Error::other("missing withdrawal"))?
                .connections
                .get(&removed.attempt),
            Some(&2)
        );
        assert!(acknowledged(&store, root.path(), id)?.is_none());
        desired_route(root.path(), id, vec![removed.clone()])?;
        assert!(withdrawn(&store, root.path(), id, &[removed.instance])?.is_none());
        Ok(())
    }

    #[test]
    fn test_dead_publisher_withdrawal_requires_a_safe_route_and_no_unpublished_owner() -> Result {
        let root = tempfile::tempdir()?;
        let store = capsid_store::testing::store()?;
        let id = WorkloadId::new();
        let removed = target();
        capsid_host::private_directory(&root.path().publisher(id))?;
        desired_route(root.path(), id, vec![removed.clone()])?;
        assert!(withdrawn(&store, root.path(), id, &[removed.instance])?.is_none());
        desired_route(root.path(), id, Vec::new())?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.path().publisher(id).lock())?;
        lock.lock()?;
        assert!(withdrawn(&store, root.path(), id, &[removed.instance])?.is_none());
        drop(lock);
        assert!(withdrawn(&store, root.path(), id, &[removed.instance])?.is_some());
        Ok(())
    }
}
