//! Named volumes.

use super::*;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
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
                store.volume_creation(request.request_id, &request.spec, request.worker)?
            {
                return encode(volume);
            }
            if let Some(node) = request.worker {
                let candidate = crate::cluster::placement_candidates(root, &Default::default())?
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
            crate::volume_jobs::check_backend(root)?;
            if crate::volume_jobs::reservations(root, store)?.memory_mib
                / crate::volume_jobs::RESERVATION_MIB
                >= crate::volume::MAX_PROVISIONING_JOBS as u64
            {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "volume provisioning capacity is busy; deleting and failed workers retain their reservations until termination").into());
            }
            worker.admit_volume(request.spec.size_mib, &store.list()?)?;
            encode(store.create_volume(request.request_id, request.spec)?)
        }
        Action::Volumes => encode(store.volumes()?),
        Action::Volume(target) => {
            let volume = store.volume(&target)?;
            let (instances, runs) = store.volume_references(volume.id)?;
            encode(crate::volume::Inspection {
                workspaces: store.volume_workspaces(volume.id)?,
                workloads: store.volume_workloads(volume.id)?,
                ownership: match volume.worker {
                    Some(worker) => crate::volume::Ownership::RemoteUnknown { worker },
                    None => crate::disk::DiskLease::ownership(
                        root,
                        crate::disk::Disk::Volume(volume.id),
                    )?,
                },
                volume,
                instances,
                runs,
            })
        }
        Action::VolumeRemove(target, request) => {
            if let Some(volume) = store.volume_removal(&target, request)? {
                return encode(volume);
            }
            if store.volume(&target)?.worker.is_none() {
                crate::volume_jobs::check_backend(root)?;
            }
            encode(store.remove_volume(&target, request)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
