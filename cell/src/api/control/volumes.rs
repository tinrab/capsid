use cell_model::{
    RequestId,
    volume::{CreateRequest, Inspection, Ownership, Volume},
};

use crate::{
    cluster,
    controller::{Context, Request},
    disk::{Disk, DiskLease},
    error::{Error, Result},
    node::Capability,
    volume::{self, MAX_PROVISIONING_JOBS},
    worker::admission::VOLUME_PROVISIONING_MEMORY_MIB,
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
        request.spec.validate()?;
        if let Some(volume) =
            store.replay_create_volume(request.request_id, &request.spec, request.worker)?
        {
            return Ok(volume);
        }

        if let Some(node) = request.worker {
            let candidate = cluster::placement_candidates(root, &Default::default())?
                .into_iter()
                .find(|candidate| {
                    candidate.node == node && candidate.report.has(Capability::RemoteVolumes)
                })
                .ok_or_else(|| {
                    Error::busy(
                        "volume creation requires the owning worker online with volume support",
                    )
                })?;
            store.admit_remote_volume(node, &candidate.report, request.spec.size_mib)?;
            return Ok(store.create_volume_on(request.request_id, request.spec, Some(node))?);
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

        worker.admit_volume(request.spec.size_mib, &store.list_instances()?)?;
        Ok(store.create_volume(request.request_id, request.spec)?)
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
