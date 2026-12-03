use cell_model::{
    RequestId, Valid,
    relocation::MoveRequest,
    volume::{CreateRequest, Inspection, MAX_PROVISIONING_JOBS, Ownership, Volume},
};
use cell_store::{node::Capability, reservation::VOLUME_PROVISIONING_MEMORY_MIB};

use crate::{
    cluster,
    controller::{Context, Request},
    disk::{Disk, DiskLease},
    error::{Error, Result},
    relocation, volume,
};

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
        let spec = Valid::create(request.spec)?;
        if let Some(volume) =
            store.replay_create_volume(request.request_id, &spec, request.worker)?
        {
            return Ok(volume);
        }

        if let Some(node) = request.worker {
            let candidate = cluster::placement_candidates(store, root, &Default::default())?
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
            return Ok(store.create_volume_on(request.request_id, spec, Some(node))?);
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
        Ok(store.create_volume(request.request_id, spec)?)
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
        Ok(Inspection {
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
                let candidate = cluster::placement_candidates(store, root, &Default::default())?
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
