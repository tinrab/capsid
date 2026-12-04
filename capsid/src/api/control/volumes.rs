use std::path::Path;

use capsid_model::{
    NodeId, RequestId, Runtime, Valid,
    relocation::MoveRequest,
    volume::{
        CreateRequest, Inspection, MAX_PROVISIONING_JOBS, Ownership, Source, State, Volume,
        backup::{self, Backup, PolicyRequest, RestoreRequest},
    },
};
use capsid_store::{
    ControllerStore, node::Capability, reservation::VOLUME_PROVISIONING_MEMORY_MIB,
};

use capsid_cluster as cluster;
use capsid_relocation as relocation;
use capsid_controller::{Context, Request};
use capsid_volume as volume;
use capsid_disk::{Disk, DiskLease};
use capsid_error::{Error, Result};

pub(crate) struct Create {
    pub(crate) request: CreateRequest,
}

impl Request for Create {
    type Reply = Volume;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Volume> {
        let Context {
            root,
            worker,
            store,
            ..
        } = context;
        let request = self.request;
        let mut spec = request.spec;
        let backup = match &request.backup {
            Some(target) => {
                let backup = store.find_backup(target.as_str())?;
                let name = spec.name;
                spec = backup.spec.clone();
                spec.name = name;
                Some(backup.id)
            }
            None => None,
        };
        let spec = Valid::create(spec)?;
        let policy = request.backups.map(Valid::create).transpose()?;
        if let Some(volume) =
            store.replay_create_volume(request.request_id, &spec, request.worker)?
        {
            return Ok(volume);
        }

        if policy.is_some() && spec.runtime == Runtime::Docker {
            return Err(Error::invalid(
                "backups cover Firecracker volumes; Docker manages its own volumes",
            ));
        }

        if let Some(node) = request.worker {
            let candidate = capsid_cluster_registry::placement::placement_candidates(store, root, &Default::default())?
                .into_iter()
                .find(|candidate| {
                    candidate.node == node && candidate.report.has(Capability::RemoteVolumes)
                })
                .ok_or_else(|| {
                    Error::busy(
                        "volume creation requires the owning worker online with volume support",
                    )
                })?;
            store.admit_remote_volume(node, &candidate.report, spec.size_mib)?;
            return Ok(store.create_volume_with(
                request.request_id,
                spec,
                Some(node),
                backup,
                policy,
            )?);
        }

        volume::check_backend(root)?;
        if volume::controller::reservations(root, store)?.memory_mib
            / VOLUME_PROVISIONING_MEMORY_MIB
            >= MAX_PROVISIONING_JOBS as u64
        {
            return Err(Error::busy(
                "volume provisioning capacity is busy; deleting and failed workers retain their reservations until termination",
            ));
        }

        worker.admit_volume(spec.size_mib, &store.list_instances()?)?;
        Ok(store.create_volume_with(request.request_id, spec, None, backup, policy)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Volume>;

    fn run(self, context: Context<'_>) -> Result<Vec<Volume>> {
        Ok(context.store.list_volumes()?)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Inspection> {
        let volume = store.find_volume(&self.target)?;
        let references = store.volume_references(volume.id)?;
        let restored_from = match volume.source {
            Some(Source::Backup { id }) => Some(store.find_backup(id)?),
            _ => None,
        };
        Ok(Inspection {
            backups: store.list_backups(Some(volume.id))?,
            restored_from,
            workspaces: store.list_volume_workspaces(volume.id)?,
            workloads: store.list_volume_workloads(volume.id)?,
            ownership: match volume.worker {
                Some(worker) => Ownership::RemoteUnknown { worker },
                None => DiskLease::ownership(root, Disk::Volume(volume.id))?,
            },
            volume,
            instances: references.instances,
            runs: references.runs,
        })
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request_id: RequestId,
}

impl Request for Remove {
    type Reply = Volume;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Volume> {
        if let Some(volume) = store.replay_remove_volume(&self.target, self.request_id)? {
            return Ok(volume);
        }

        if store.find_volume(&self.target)?.worker.is_none() {
            volume::check_backend(root)?;
        }
        Ok(store.remove_volume(&self.target, self.request_id)?)
    }
}

pub(crate) struct Move {
    pub(crate) target: String,

    pub(crate) request: MoveRequest,
}

impl Request for Move {
    type Reply = Volume;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Volume> {
        let volume = store.find_volume(&self.target)?;
        let node = match self.request.node {
            Some(node) => {
                let candidate = capsid_cluster_registry::placement::placement_candidates(store, root, &Default::default())?
                    .into_iter()
                    .find(|candidate| {
                        candidate.node == node && candidate.report.has(Capability::RemoteVolumes)
                    })
                    .ok_or_else(|| {
                        Error::busy("a volume moves only to an online worker with volume support")
                    })?;
                if volume.moving.is_none() {
                    store.admit_remote_volume(node, &candidate.report, volume.spec.size_mib)?;
                }
                node
            }
            None => relocation::volume_target(store, root, &volume)?
                .ok_or_else(|| Error::busy("no other online worker has room for the volume"))?,
        };
        Ok(store.move_volume(&self.target, &self.request, node, None)?)
    }
}

pub(crate) struct CreateBackup {
    pub(crate) target: String,

    pub(crate) request: backup::CreateRequest,
}

impl Request for CreateBackup {
    type Reply = Backup;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { store, wall, .. }: Context<'_>) -> Result<Backup> {
        Ok(store.create_backup(&self.target, &self.request, wall)?)
    }
}

pub(crate) struct ListBackups {
    pub(crate) volume: Option<String>,
}

impl Request for ListBackups {
    type Reply = Vec<Backup>;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Vec<Backup>> {
        // A removed volume's backups stay listed under its ID.
        let volume = match self.volume {
            Some(target) => Some(store.find_volume(target.as_str())?.id),
            None => None,
        };
        Ok(store.list_backups(volume)?)
    }
}

pub(crate) struct GetBackup {
    pub(crate) target: String,
}

impl Request for GetBackup {
    type Reply = Backup;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Backup> {
        Ok(store.find_backup(self.target.as_str())?)
    }
}

pub(crate) struct RemoveBackup {
    pub(crate) target: String,

    pub(crate) request_id: RequestId,
}

impl Request for RemoveBackup {
    type Reply = Backup;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Backup> {
        Ok(store.remove_backup(&self.target, self.request_id)?)
    }
}

pub(crate) struct SetPolicy {
    pub(crate) target: String,

    pub(crate) request: PolicyRequest,
}

impl Request for SetPolicy {
    type Reply = Volume;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Volume> {
        let policy = self.request.policy.map(Valid::create).transpose()?;
        Ok(store.set_backup_policy(&self.target, policy)?)
    }
}

pub(crate) struct Restore {
    pub(crate) target: String,

    pub(crate) request: RestoreRequest,
}

impl Request for Restore {
    type Reply = Volume;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(
        self,
        Context {
            root,
            worker,
            store,
            ..
        }: Context<'_>,
    ) -> Result<Volume> {
        if let Some(volume) = store.replay_restore_volume(&self.target, self.request.request_id)? {
            return Ok(volume);
        }

        let old = store.find_volume(&self.target)?;
        let node = match (self.request.node, old.worker) {
            (Some(node), _) => Some(admit_on(store, root, node, old.spec.size_mib)?),
            (None, Some(_)) if old.state == State::Lost => Some(
                relocation::volume_target(store, root, &old)?
                    .ok_or_else(|| Error::busy("no online worker has room for the volume"))?,
            ),
            (None, Some(node)) => Some(admit_on(store, root, node, old.spec.size_mib)?),
            (None, None) => {
                volume::check_backend(root)?;
                worker.admit_volume(old.spec.size_mib, &store.list_instances()?)?;
                None
            }
        };
        Ok(store.restore_volume(&self.target, &self.request, node, None)?)
    }
}

fn admit_on(store: &ControllerStore, root: &Path, node: NodeId, size_mib: u64) -> Result<NodeId> {
    let candidate = capsid_cluster_registry::placement::placement_candidates(store, root, &Default::default())?
        .into_iter()
        .find(|candidate| candidate.node == node && candidate.report.has(Capability::RemoteVolumes))
        .ok_or_else(|| Error::busy("the worker is not online with volume support"))?;
    store.admit_remote_volume(node, &candidate.report, size_mib)?;
    Ok(node)
}
