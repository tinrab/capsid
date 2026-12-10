use std::fs;

use capsid_bundle as bundle;
use capsid_checkpoint::transfer as checkpoints;
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_cluster_registry::Worker;
use capsid_dataset::{self as dataset, Key};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, BackupId, CheckpointId, DesiredState, InstanceId, NodeId, RequestId, VolumeId,
    checkpoint::{Checkpoint, Export, State},
    time::UnixMillis,
    volume::{self, Volume, backup::Backup},
};
use capsid_placement::node::{Capability, Report};
use capsid_protocol::ContentDigest;
use capsid_store::{ControllerStore, ManagementLease};
use capsid_transfer::{Part, Step};
use capsid_volume::{backup as volume_backup, transfer as volumes};

use crate::{
    artifacts::read_object_chunk,
    dispatch::{
        Artifact, Asset, BundleChunk, CheckpointChunk, DatasetCheck, DatasetChecked, DatasetChunk,
        Image, ImageRequest, Progress, Subject, UploadCheck, VolumeChunk,
    },
};

// A piece of a file that a worker may read. The control loop checks the
// request, and the file is read outside it.
pub(crate) enum ArtifactSource {
    Object {
        image: ContentDigest,
        digest: ContentDigest,
        offset: u64,
    },
    Bundle {
        id: ContentDigest,
        offset: u64,
    },
    Dataset {
        version: Key,
        file: Option<ContentDigest>,
        offset: u64,
    },
    Checkpoint {
        id: CheckpointId,
        part: Part,
        offset: u64,
    },
    Volume {
        id: VolumeId,
        part: Part,
        offset: u64,
    },
    Backup {
        id: BackupId,
        part: Part,
        offset: u64,
    },
}

impl ArtifactSource {
    pub(crate) fn read(&self, root: &StateRoot) -> Result<Vec<u8>> {
        match self {
            Self::Object {
                image,
                digest,
                offset,
            } => read_object_chunk(root, image, digest, *offset),
            Self::Bundle { id, offset } => bundle::read_chunk(root, id, *offset, CHUNK_BYTES),
            Self::Dataset {
                version,
                file,
                offset,
            } => dataset::read(root, version, file.as_ref(), *offset, CHUNK_BYTES),
            Self::Checkpoint { id, part, offset } => checkpoints::read(root, *id, part, *offset),
            Self::Volume { id, part, offset } => volumes::read(root, *id, part, *offset),
            Self::Backup { id, part, offset } => volume_backup::read(root, *id, part, *offset),
        }
    }
}

// Where the files of an upload go, which are written outside the control loop.
pub(crate) enum UploadTarget {
    // The controllers already have all of it, or don't want it any more.
    Finished,
    Checkpoint(Box<Checkpoint>),
    Volume(Box<Volume>),
    Backup(Box<Backup>),
}

impl UploadTarget {
    // Returns whether the files are complete.
    pub(crate) fn receive(&self, root: &StateRoot, step: Step) -> Result<bool> {
        match self {
            Self::Finished => Ok(true),
            Self::Checkpoint(record) => {
                let manifest = record
                    .manifest
                    .as_ref()
                    .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
                checkpoints::receive(root, manifest, step)
            }
            Self::Volume(record) => volumes::receive(root, record, step),
            Self::Backup(record) => volume_backup::receive(root, record, step),
        }
    }
}

pub(crate) fn source(worker: Worker<'_>, request: Artifact) -> Result<ArtifactSource> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    let session = match &request {
        Artifact::Image(request) => request.session,
        Artifact::Bundle(request) => request.session,
        Artifact::Dataset(request) => request.session,
        Artifact::Checkpoint(request) => request.session,
        Artifact::Volume(request) => request.session,
    };
    let node = session.node;
    registry.with_execution(peer, session, epoch, now, |report| match request {
        Artifact::Image(request) => image_object(store, node, report, request, now.wall),
        Artifact::Bundle(request) => bundle_chunk(store, node, request),
        Artifact::Dataset(request) => dataset_chunk(store, node, request),
        Artifact::Checkpoint(request) => checkpoint_chunk(root, store, node, request),
        Artifact::Volume(request) => volume_chunk(store, node, request),
    })
}

fn image_object(
    store: &ControllerStore,
    node: NodeId,
    report: &Report,
    request: Asset,
    now: UnixMillis,
) -> Result<ArtifactSource> {
    let instance = store.find_instance(request.instance)?;
    let allowed_image = match request.management {
        Some(id) => {
            if !report.has(Capability::Management) {
                return Err(Error::denied(
                    "worker has no management artifact capability",
                ));
            }

            let lease = management_grant(store, node, id, now)?;
            if lease.intent.instance != request.instance {
                return Err(Error::denied(
                    "management artifact belongs to another instance",
                ));
            }
            lease.intent.runtime_image
        }
        None => Some(instance.spec.image),
    };
    if instance.worker != node || allowed_image.as_ref() != Some(&request.image) {
        return Err(Error::denied(
            "artifact does not belong to an assigned worker image",
        ));
    }
    Ok(ArtifactSource::Object {
        image: request.image,
        digest: request.digest,
        offset: request.offset,
    })
}

fn bundle_chunk(
    store: &ControllerStore,
    node: NodeId,
    request: BundleChunk,
) -> Result<ArtifactSource> {
    let instance = store.find_instance(request.instance)?;
    if instance.worker != node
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
    Ok(ArtifactSource::Bundle {
        id: request.bundle,
        offset: request.offset,
    })
}

fn dataset_chunk(
    store: &ControllerStore,
    node: NodeId,
    request: DatasetChunk,
) -> Result<ArtifactSource> {
    let DatasetChunk {
        version,
        file,
        offset,
        ..
    } = request;
    let instance = store.find_instance(request.instance)?;
    let reads = instance
        .spec
        .datasets
        .iter()
        .filter_map(Key::of)
        .any(|key| key == version);
    if instance.worker != node || !reads {
        return Err(Error::denied(
            "dataset does not belong to an assigned worker instance",
        ));
    }

    if let Some(file) = &file
        && !store.dataset_has_file(version.project, &version.manifest, file)?
    {
        return Err(Error::denied("the file is not in this version"));
    }
    Ok(ArtifactSource::Dataset {
        version,
        file,
        offset,
    })
}

pub(crate) fn dataset_output(worker: Worker<'_>, request: &DatasetCheck) -> Result<Option<u64>> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    let node = request.session.node;
    let output = &request.output;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        let instance = store.find_instance(output.instance)?;
        if instance.worker != node {
            return Err(Error::denied(
                "the dataset was written by an instance of another worker",
            ));
        }

        let dataset = store.written_dataset(&instance, output.dataset)?;
        if dataset.project != output.key.project {
            return Err(Error::denied("the dataset belongs to another project"));
        }

        match &request.step {
            DatasetChecked::Start => Ok(None),
            DatasetChecked::Piece(file) => Ok(store.admit_dataset_file(&dataset, file)?),
            DatasetChecked::Publish(manifest) => {
                // Sent again, it finds the version that it made before.
                let id = RequestId::derived(
                    RequestId::from_uuid(output.attempt.as_uuid()),
                    &format!("dataset/{}", output.dataset),
                );
                store.publish_dataset(id, dataset.id, manifest, now.wall)?;
                Ok(None)
            }
        }
    })
}

// Serves a checkpoint exported to the controllers to a worker that
// restores it.
fn checkpoint_chunk(
    root: &StateRoot,
    store: &ControllerStore,
    node: NodeId,
    request: CheckpointChunk,
) -> Result<ArtifactSource> {
    let instance = store.find_instance(request.instance)?;
    let source = store.checkpoint_restore(instance.id, instance.attempt)?;
    if instance.worker != node || source.map(|source| source.checkpoint) != Some(request.checkpoint)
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
    Ok(ArtifactSource::Checkpoint {
        id: record.id,
        part: request.part,
        offset: request.offset,
    })
}

fn volume_chunk(
    store: &ControllerStore,
    node: NodeId,
    request: VolumeChunk,
) -> Result<ArtifactSource> {
    let VolumeChunk { part, offset, .. } = request;
    match store.find_volume(request.volume)?.source {
        Some(volume::Source::Volume { id }) => {
            let source = store.volume_import(id, node)?;
            if source.moving.as_ref().map(|moving| moving.export) != Some(volume::Export::Ready) {
                return Err(Error::busy(
                    "the moving volume is still being exported to the controllers",
                ));
            }
            Ok(ArtifactSource::Volume {
                id: source.id,
                part,
                offset,
            })
        }
        Some(volume::Source::Backup { .. }) => Ok(ArtifactSource::Backup {
            id: store.backup_import(request.volume, node)?.id,
            part,
            offset,
        }),
        None => Err(Error::conflict("the volume imports no data")),
    }
}

// Checks a checkpoint that the worker holding it exports, or the data of a
// volume or backup it moves, and records it once its files are complete.
pub(crate) fn upload(worker: Worker<'_>, request: &UploadCheck) -> Result<UploadTarget> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    let (node, progress) = (request.session.node, &request.progress);
    registry.with_execution(peer, request.session, epoch, now, |_| {
        match request.subject {
            Subject::Checkpoint { id } => receive_checkpoint(store, node, id, progress),
            Subject::Volume { id } => receive_volume(store, node, id, progress),
            Subject::Backup { id } => receive_backup(store, node, id, progress, now.wall),
        }
    })
}

fn receive_checkpoint(
    store: &mut ControllerStore,
    node: NodeId,
    id: CheckpointId,
    progress: &Progress,
) -> Result<UploadTarget> {
    let record = store.find_checkpoint(id)?;
    if store.find_instance(record.instance)?.worker != node {
        return Err(Error::denied(
            "the upload belongs to an instance of another worker",
        ));
    }

    if record.state != State::Ready {
        return Err(Error::conflict("checkpoint is not ready to export"));
    }

    match (record.export, progress) {
        (None, _) => Err(Error::conflict("checkpoint export was not requested")),
        (Some(Export::Ready), _) => Ok(UploadTarget::Finished),
        (Some(Export::Requested), Progress::Receiving) => {
            Ok(UploadTarget::Checkpoint(Box::new(record)))
        }
        (Some(Export::Requested), Progress::Complete) => {
            store.finish_checkpoint_export(record.id)?;
            Ok(UploadTarget::Finished)
        }
        (Some(Export::Requested), Progress::Failed { reason }) => Err(Error::internal(format!(
            "the worker could not export the checkpoint: {reason}"
        ))),
    }
}

fn receive_volume(
    store: &mut ControllerStore,
    node: NodeId,
    id: VolumeId,
    progress: &Progress,
) -> Result<UploadTarget> {
    let record = store.find_volume(id)?;
    if record.worker != node {
        return Err(Error::denied(
            "the upload belongs to a volume of another worker",
        ));
    }

    match (record.moving.as_ref().map(|moving| moving.export), progress) {
        (None, _) => Err(Error::conflict("the volume is not moving")),
        (Some(volume::Export::Ready), _) => Ok(UploadTarget::Finished),
        (Some(volume::Export::Requested), Progress::Receiving) => {
            Ok(UploadTarget::Volume(Box::new(record)))
        }
        (Some(volume::Export::Requested), Progress::Complete) => {
            store.finish_volume_export(record.id)?;
            Ok(UploadTarget::Finished)
        }
        (Some(volume::Export::Requested), Progress::Failed { reason }) => Err(Error::internal(
            format!("the worker could not export the volume: {reason}"),
        )),
    }
}

fn receive_backup(
    store: &mut ControllerStore,
    node: NodeId,
    id: BackupId,
    progress: &Progress,
    now: UnixMillis,
) -> Result<UploadTarget> {
    let record = store.find_backup(id)?;
    if record.worker != node {
        return Err(Error::denied(
            "the upload belongs to a backup of another worker",
        ));
    }

    match (&record.state, progress) {
        (volume::backup::State::Ready, _) => Ok(UploadTarget::Finished),
        (volume::backup::State::Failed { .. }, _) => Err(Error::conflict("the backup failed")),
        (volume::backup::State::Creating, Progress::Receiving) => {
            Ok(UploadTarget::Backup(Box::new(record)))
        }
        (volume::backup::State::Creating, Progress::Complete) => {
            store.finish_backup(id, now)?;
            Ok(UploadTarget::Finished)
        }
        (volume::backup::State::Creating, Progress::Failed { reason }) => {
            store.fail_backup(id, reason)?;
            Ok(UploadTarget::Finished)
        }
    }
}

pub(crate) fn image(worker: Worker<'_>, request: &ImageRequest) -> Result<Option<Image>> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    let node = request.session.node;
    registry.with_execution(peer, request.session, epoch, now, |report| {
        match request.management {
            Some(id) => management_image(root, store, node, report, id, now.wall).map(Some),
            None => instance_image(root, store, node, request.instance),
        }
    })
}

fn prepared_manifest(root: &StateRoot, id: &ContentDigest) -> Result<Vec<u8>> {
    Ok(fs::read(root.image(id).manifest())?)
}

fn management_image(
    root: &StateRoot,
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

fn instance_image(
    root: &StateRoot,
    store: &ControllerStore,
    node: NodeId,
    id: InstanceId,
) -> Result<Option<Image>> {
    let instance = store.find_instance(id)?;
    if instance.worker != node {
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

fn management_grant(
    store: &ControllerStore,
    node: NodeId,
    id: AttemptId,
    now: UnixMillis,
) -> Result<ManagementLease> {
    let lease = store.find_management_lease(id).map_err(|error| {
        if error.is_not_found() {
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
