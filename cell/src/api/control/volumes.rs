use std::io;

use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, Error, encode},
    cluster,
    disk::{Disk, DiskLease},
    node::Capability,
    volume::{Inspection, MAX_PROVISIONING_JOBS, Ownership},
    volume_jobs::{self, RESERVATION_MIB},
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        Action::VolumeCreate(request) => {
            request.spec.validate()?;
            if let Some(volume) =
                store.replay_create_volume(request.request_id, &request.spec, request.worker)?
            {
                return encode(volume);
            }

            if let Some(node) = request.worker {
                let candidate = cluster::placement_candidates(root, &Default::default())?
                    .into_iter()
                    .find(|candidate| {
                        candidate.node == node && candidate.report.has(Capability::RemoteVolumes)
                    })
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "volume creation requires the owning worker online with volume support",
                        )
                    })?;
                store.admit_remote_volume(node, &candidate.report, request.spec.size_mib)?;
                return encode(store.create_volume_on(
                    request.request_id,
                    request.spec,
                    Some(node),
                )?);
            }

            volume_jobs::check_backend(root)?;
            if volume_jobs::reservations(root, store)?.memory_mib / RESERVATION_MIB
                >= MAX_PROVISIONING_JOBS as u64
            {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "volume provisioning capacity is busy; deleting and failed workers retain their reservations until termination").into());
            }

            worker.admit_volume(request.spec.size_mib, &store.list_instances()?)?;
            encode(store.create_volume(request.request_id, request.spec)?)
        }
        Action::Volumes => encode(store.list_volumes()?),
        Action::Volume(target) => {
            let volume = store.find_volume(&target)?;
            let references = store.volume_references(volume.id)?;
            encode(Inspection {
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
        Action::VolumeRemove(target, request) => {
            if let Some(volume) = store.replay_remove_volume(&target, request)? {
                return encode(volume);
            }

            if store.find_volume(&target)?.worker.is_none() {
                volume_jobs::check_backend(root)?;
            }
            encode(store.remove_volume(&target, request)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
