use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::Path,
};

use capsid_artifact::image;
use capsid_bundle as bundle;
use capsid_checkpoint::transfer as checkpoints;
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_cluster_registry::Worker;
use capsid_database::StoreError;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, BackupId, CheckpointId, DesiredState, InstanceId, NodeId, TemplateId, VolumeId,
    checkpoint::{Export, State},
    template,
    time::UnixMillis,
    volume,
};
use capsid_placement::node::{Capability, Report};
use capsid_protocol::ContentDigest;
use capsid_store::{ControllerStore, ManagementLease};
use capsid_template::transfer;
use capsid_transfer::Step;
use capsid_volume::{backup as volume_backup, transfer as volumes};

use crate::dispatch::{
    Asset, BundleChunk, CheckpointChunk, Image, Subject, TemplateChunk, Upload, VolumeChunk,
};

pub(crate) fn asset(worker: Worker<'_>, request: &Asset) -> Result<Vec<u8>> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |report| {
        let allowed_image = match request.management {
            Some(id) => {
                if !report.has(Capability::Management) {
                    return Err(Error::denied(
                        "worker has no management artifact capability",
                    ));
                }

                let lease = management_grant(store, request.session.node, id, now.wall)?;
                if lease.intent.instance != request.instance {
                    return Err(Error::denied(
                        "management artifact belongs to another instance",
                    ));
                }
                lease.intent.runtime_image
            }
            None => Some(store.find_instance(request.instance)?.spec.image),
        };
        let instance = store.find_instance(request.instance)?;
        if instance.worker != Some(request.session.node)
            || allowed_image.as_ref() != Some(&request.image)
        {
            return Err(Error::denied(
                "artifact does not belong to an assigned worker image",
            ));
        }
        read_chunk(root, request)
    })
}

pub(crate) fn bundle(worker: Worker<'_>, request: &BundleChunk) -> Result<Vec<u8>> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        let instance = store.find_instance(request.instance)?;
        if instance.worker != Some(request.session.node)
            || !instance
                .spec
                .bundles
                .iter()
                .any(|mount| mount.bundle == request.bundle)
        {
            return Err(Error::denied(
                "bundle does not belong to an assigned worker instance",
            ));
        }
        bundle::read_chunk(root, &request.bundle, request.offset, CHUNK_BYTES)
    })
}

pub(crate) fn template(worker: Worker<'_>, request: &TemplateChunk) -> Result<Vec<u8>> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        let instance = store.find_instance(request.instance)?;
        if instance.worker != Some(request.session.node)
            || instance.spec.template.as_ref().map(|disk| disk.id) != Some(request.template)
        {
            return Err(Error::denied(
                "template does not belong to an assigned worker instance",
            ));
        }
        transfer::read(root, request.template, &request.part, request.offset)
    })
}

// Serves a checkpoint exported to the controllers to a worker that
// restores it.
pub(crate) fn checkpoint(worker: Worker<'_>, request: &CheckpointChunk) -> Result<Vec<u8>> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        let instance = store.find_instance(request.instance)?;
        let source = store.checkpoint_restore(instance.id, instance.attempt)?;
        if instance.worker != Some(request.session.node)
            || source.map(|source| source.checkpoint) != Some(request.checkpoint)
        {
            return Err(Error::denied(
                "checkpoint does not belong to an assigned worker restore",
            ));
        }

        let record = store.find_checkpoint(request.checkpoint)?;
        if record.export != Some(Export::Ready) || !checkpoints::present(root, record.id) {
            return Err(Error::busy(
                "checkpoint is still being exported to the controllers",
            ));
        }
        checkpoints::read(root, record.id, &request.part, request.offset)
    })
}

pub(crate) fn volume(worker: Worker<'_>, request: &VolumeChunk) -> Result<Vec<u8>> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        let node = request.session.node;
        match store.find_volume(request.volume)?.source {
            Some(volume::Source::Volume { id }) => {
                let source = store.volume_import(id, node)?;
                if source.moving.as_ref().map(|moving| moving.export) != Some(volume::Export::Ready)
                {
                    return Err(Error::busy(
                        "the moving volume is still being exported to the controllers",
                    ));
                }
                volumes::read(root, source.id, &request.part, request.offset)
            }
            Some(volume::Source::Backup { .. }) => {
                let backup = store.backup_import(request.volume, node)?;
                volume_backup::read(root, backup.id, &request.part, request.offset)
            }
            None => Err(Error::conflict("the volume imports no data")),
        }
    })
}

// Receives a checkpoint that the worker holding it exports, a template
// that a worker captured from an instance it ran, or the data of a
// volume that moves.
pub(crate) fn upload(worker: Worker<'_>, request: Upload) -> Result<bool> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    let node = request.session.node;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        match request.subject {
            Subject::Checkpoint { id } => receive_checkpoint(root, store, node, id, request.step),
            Subject::Template { id } => receive_template(root, store, node, id, request.step),
            Subject::Volume { id } => receive_volume(root, store, node, id, request.step),
            Subject::Backup { id } => receive_backup(root, store, node, id, request.step, now.wall),
        }
    })
}

fn source_worker(store: &ControllerStore, instance: InstanceId, node: NodeId) -> Result<()> {
    if store.find_instance(instance)?.worker != Some(node) {
        return Err(Error::denied(
            "the upload belongs to an instance of another worker",
        ));
    }
    Ok(())
}

fn receive_checkpoint(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: CheckpointId,
    step: Step,
) -> Result<bool> {
    let record = store.find_checkpoint(id)?;
    source_worker(store, record.instance, node)?;
    if record.state != State::Ready {
        return Err(Error::conflict("checkpoint is not ready to export"));
    }

    match record.export {
        Some(Export::Ready) => Ok(true),
        Some(Export::Requested) => {
            let manifest = record
                .manifest
                .as_ref()
                .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
            let finished = checkpoints::receive(root, manifest, step)?;
            if finished {
                store.finish_checkpoint_export(record.id)?;
            }
            Ok(finished)
        }
        None => Err(Error::conflict("checkpoint export was not requested")),
    }
}

fn receive_template(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: TemplateId,
    step: Step,
) -> Result<bool> {
    let record = store.find_template(id)?;
    source_worker(store, record.instance, node)?;
    // A capture the operator removed or that already finished needs no more.
    if record.state != template::State::Creating {
        return Ok(true);
    }

    let mut next = record.clone();
    next.blocked = None;
    if let Step::Fail { reason } = step {
        next.state = template::State::Failed { reason };
        store.observe_template(&record, &next)?;
        return Ok(true);
    }

    let Some(manifest) = transfer::receive(root, &record, step)? else {
        return Ok(false);
    };
    next.manifest = Some(manifest);
    next.state = template::State::Ready;
    store.observe_template(&record, &next)?;
    Ok(true)
}

fn receive_volume(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: VolumeId,
    step: Step,
) -> Result<bool> {
    let record = store.find_volume(id)?;
    if record.worker != Some(node) {
        return Err(Error::denied(
            "the upload belongs to a volume of another worker",
        ));
    }

    match record.moving.as_ref().map(|moving| moving.export) {
        Some(volume::Export::Ready) => Ok(true),
        Some(volume::Export::Requested) => {
            if let Step::Fail { reason } = step {
                return Err(Error::internal(format!(
                    "the worker could not export the volume: {reason}"
                )));
            }

            let finished = volumes::receive(root, &record, step)?;
            if finished {
                store.finish_volume_export(record.id)?;
            }
            Ok(finished)
        }
        None => Err(Error::conflict("the volume is not moving")),
    }
}

fn receive_backup(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: BackupId,
    step: Step,
    now: UnixMillis,
) -> Result<bool> {
    let record = store.find_backup(id)?;
    if record.worker != Some(node) {
        return Err(Error::denied(
            "the upload belongs to a backup of another worker",
        ));
    }

    match record.state {
        volume::backup::State::Ready => Ok(true),
        volume::backup::State::Failed { .. } => Err(Error::conflict("the backup failed")),
        volume::backup::State::Creating => {
            if let Step::Fail { reason } = step {
                store.fail_backup(id, &reason)?;
                return Ok(true);
            }

            let finished = volume_backup::receive(root, &record, step)?;
            if finished {
                store.finish_backup(id, now)?;
            }
            Ok(finished)
        }
    }
}

fn prepared_manifest(root: &Path, id: &ContentDigest) -> Result<Vec<u8>> {
    Ok(fs::read(root.image(id).manifest())?)
}

pub(crate) fn management_image(
    root: &Path,
    store: &ControllerStore,
    node: NodeId,
    report: &Report,
    id: AttemptId,
    now: UnixMillis,
) -> Result<Image> {
    if !report.has(Capability::Management) {
        return Err(Error::denied("worker has no management image capability"));
    }

    let lease = management_grant(store, node, id, now)?;
    let image = lease
        .intent
        .runtime_image
        .ok_or_else(|| Error::denied("management grant has no runtime variant"))?;
    Ok(Image {
        management: Some(id),
        instance: lease.intent.instance,
        manifest: prepared_manifest(root, &image)?,
        id: image,
    })
}

pub(crate) fn instance_image(
    root: &Path,
    store: &ControllerStore,
    node: NodeId,
    id: InstanceId,
) -> Result<Option<Image>> {
    let instance = store.find_instance(id)?;
    if instance.worker != Some(node) {
        return Err(Error::denied("image request belongs to another worker"));
    }

    if instance.desired != DesiredState::Running {
        return Ok(None);
    }
    Ok(Some(Image {
        management: None,
        instance: id,
        manifest: prepared_manifest(root, &instance.spec.image)?,
        id: instance.spec.image,
    }))
}

fn read_chunk(root: &Path, request: &Asset) -> Result<Vec<u8>> {
    let directory = root.image(&request.image);
    let manifest = fs::read(directory.manifest())?;
    let objects = image::transfer_objects(&request.image, &manifest)?;
    let object = objects
        .iter()
        .find(|object| object.digest == request.digest)
        .ok_or_else(|| Error::denied("artifact is outside the assigned image"))?;
    if request.offset >= object.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let mut file = File::open(directory.join(request.digest.hex()))?;
    if file.metadata()?.len() != object.bytes {
        return Err(Error::internal(
            "cached artifact length differs from its manifest",
        ));
    }

    file.seek(SeekFrom::Start(request.offset))?;
    let mut bytes = Vec::with_capacity(CHUNK_BYTES);
    file.take(CHUNK_BYTES as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn management_grant(
    store: &ControllerStore,
    node: NodeId,
    id: AttemptId,
    now: UnixMillis,
) -> Result<ManagementLease> {
    let lease = store.find_management_lease(id).map_err(|error| {
        if matches!(error, StoreError::NotFound { .. }) {
            Error::denied("management artifact has no accepted grant")
        } else {
            error.into()
        }
    })?;
    if lease.node != node
        || !lease.intent.open_at(now)
        || lease.state.terminated()
        || !store.management_accepted(id)?
    {
        return Err(Error::denied(
            "management artifact requires a live accepted grant",
        ));
    }
    Ok(lease)
}
