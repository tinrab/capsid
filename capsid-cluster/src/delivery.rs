use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_artifact::{ArtifactCache, ManifestSpec, WriterKind, image};
use capsid_bundle as bundle;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_error::{Error, Result};
use capsid_host::{StateLayout, diagnostic};
use capsid_identity::Membership;
use capsid_membership::load_membership;
use capsid_model::{
    AttemptId, CheckpointId, DesiredState, InstanceId, ObservedState, TransferId,
    cluster::{Role, WorkerSession},
    management::Desired,
    private_network::Network,
    template::{Disk, Template},
    time::UnixMillis,
    volume::Volume,
};
use capsid_protocol::{ContentDigest, ErrorReport, reason};
use capsid_supervisor::snapshot;
use capsid_template::{files, transfer};
use capsid_transfer::{Part, Step, checkpoint as checkpoints};
use capsid_volume::{backup as volume_backup, directory as volume_directory, transfer as volumes};
use capsid_worker_journal::WorkerJournal;
use tokio::task::JoinSet;

use super::{
    dispatch::{
        Artifact, Asset, BundleChunk, CheckpointChunk, Image, Polled, Subject, TemplateChunk,
        Upload, VolumeChunk, WorkerPoll,
    },
    polling::{SessionPoller, SessionWork},
};

const POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Assignment {
    pub session: WorkerSession,
    pub volumes: bool,
}

// What the delivery task runs: a download for an instance, which stops once
// the instance is no longer wanted, or an upload of a checkpoint or template
// made from a stopped source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Work {
    Download(InstanceId, Option<AttemptId>),
    Upload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ImageRequest {
    Busy,
    Application,
    Management,
}

pub(crate) struct Delivery {
    poller: SessionPoller<Assignment>,
    error: Arc<Mutex<Option<String>>>,
}

impl Delivery {
    pub(crate) fn start(root: PathBuf) -> Result<Self> {
        ArtifactCache::configure(&root, None)?;
        let error = Arc::new(Mutex::new(None));
        let work = Downloads {
            root,
            bundles_swept: None,
            running: JoinSet::new(),
            active: None,
            prefer: ImageRequest::Application,
            download_error: None,
            error: Arc::clone(&error),
        };
        let poller = SessionPoller::start("worker execution poll", POLL_INTERVAL, work);
        Ok(Self { poller, error })
    }

    pub(crate) fn update(&self, assignment: Option<Assignment>) {
        self.poller.update(assignment);
    }

    pub(crate) fn error(&self) -> Option<String> {
        capsid_host::lock(&self.error).clone()
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.poller.shutdown().await
    }
}

struct Downloads {
    root: PathBuf,
    bundles_swept: Option<Instant>,
    running: JoinSet<Result<()>>,
    active: Option<Work>,
    prefer: ImageRequest,
    download_error: Option<String>,
    error: Arc<Mutex<Option<String>>>,
}

impl Downloads {
    fn collect(&mut self) {
        while let Some(result) = self.running.try_join_next() {
            self.active = None;
            self.download_error = result
                .map_err(Error::from)
                .flatten()
                .err()
                .map(|error| error.report().to_string());
        }
    }

    fn start(&mut self, session: WorkerSession, image: Image) {
        self.active = Some(Work::Download(image.instance, image.management));
        self.prefer = if image.management.is_none() {
            ImageRequest::Management
        } else {
            ImageRequest::Application
        };
        let root = self.root.clone();
        self.running
            .spawn(async move { install(&root, session, &image).await });
    }

    fn sweep_bundles(&mut self) -> Result<()> {
        if self
            .bundles_swept
            .is_some_and(|swept| swept.elapsed() < bundle::SWEEP_INTERVAL)
        {
            return Ok(());
        }

        self.bundles_swept = Some(Instant::now());
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        let referenced = journal
            .list_execution_instances()?
            .into_iter()
            .flat_map(|instance| instance.spec.bundles)
            .map(|mount| mount.bundle)
            .collect();
        bundle::sweep(&self.root, &referenced)?;
        let templates = journal
            .list_execution_instances()?
            .into_iter()
            .filter_map(|instance| instance.spec.template.map(|disk| disk.id))
            .collect();
        transfer::sweep(&self.root, &templates)?;
        let restores = journal
            .list_restore_sources()?
            .into_iter()
            .map(|(_, source)| source.checkpoint)
            .collect();
        checkpoints::sweep(&self.root, &restores)?;
        snapshot::sweep(&self.root)?;
        Ok(())
    }

    fn fetch_template(&mut self, session: WorkerSession, instance: InstanceId, disk: Disk) {
        self.active = Some(Work::Download(instance, None));
        let root = self.root.clone();
        self.running
            .spawn(async move { fetch_template(&root, session, instance, &disk).await });
    }

    fn fetch_checkpoint(&mut self, session: WorkerSession, instance: InstanceId, id: CheckpointId) {
        self.active = Some(Work::Download(instance, None));
        let root = self.root.clone();
        self.running
            .spawn(async move { fetch_checkpoint(&root, session, instance, id).await });
    }

    fn export(&mut self, session: WorkerSession, id: CheckpointId) {
        self.active = Some(Work::Upload);
        let root = self.root.clone();
        self.running
            .spawn(async move { export(&root, session, id).await });
    }

    fn capture(&mut self, session: WorkerSession, record: Template) {
        self.active = Some(Work::Upload);
        let root = self.root.clone();
        self.running
            .spawn(async move { capture_template(&root, session, &record).await });
    }

    fn export_volume(&mut self, session: WorkerSession, volume: Volume) {
        self.active = Some(Work::Upload);
        let root = self.root.clone();
        self.running
            .spawn(async move { export_volume(&root, session, &volume).await });
    }

    fn back_up_volume(&mut self, session: WorkerSession, volume: Volume) {
        self.active = Some(Work::Upload);
        let root = self.root.clone();
        self.running
            .spawn(async move { back_up_volume(&root, session, &volume).await });
    }

    fn import_volume(&mut self, session: WorkerSession, volume: Volume) {
        self.active = Some(Work::Upload);
        let root = self.root.clone();
        self.running
            .spawn(async move { import_volume(&root, session, &volume).await });
    }

    fn fetch(&mut self, session: WorkerSession, instance: InstanceId, id: ContentDigest) {
        self.active = Some(Work::Download(instance, None));
        let root = self.root.clone();
        self.running
            .spawn(async move { fetch_bundle(&root, session, instance, &id).await });
    }

    // Stops a download whose instance or management grant is no longer wanted.
    async fn prune(&mut self) {
        let Some(Work::Download(id, management)) = self.active else {
            return;
        };
        let wanted = WorkerJournal::open(&self.root.worker_db())
            .map_err(Error::from)
            .and_then(|journal| wanted(&journal, id, management));
        if !matches!(wanted, Ok(true)) {
            self.reset().await;
            self.download_error = None;
        }
    }

    fn report(&mut self, control_error: Option<String>) {
        let error = control_error
            .or_else(|| self.download_error.clone())
            .map(|error| reason::truncate(&error));
        let mut slot = capsid_host::lock(&self.error);
        if let Some(error) = &error
            && slot.as_ref() != Some(error)
        {
            diagnostic::error!("worker execution poll: {error}");
        }

        *slot = error;
    }
}

impl SessionWork<Assignment> for Downloads {
    async fn poll(&mut self, assignment: Assignment) {
        self.collect();
        let image = if self.active.is_some() {
            ImageRequest::Busy
        } else {
            self.prefer
        };
        let result = poll(&self.root, assignment.session, image, assignment.volumes).await;
        let control_error = match result {
            Ok(Some(image)) if self.active.is_none() => {
                self.start(assignment.session, image);
                None
            }
            Ok(_) => None,
            Err(error) => Some(error.report().to_string()),
        };
        if self.active.is_none() && control_error.is_none() {
            match missing_bundle(&self.root) {
                Ok(Some((instance, id))) => self.fetch(assignment.session, instance, id),
                Ok(None) => {}
                Err(error) => self.download_error = Some(error.report().to_string()),
            }
        }

        if self.active.is_none() && control_error.is_none() {
            match missing_template(&self.root) {
                Ok(Some((instance, disk))) => {
                    self.fetch_template(assignment.session, instance, disk);
                }
                Ok(None) => {}
                Err(error) => self.download_error = Some(error.report().to_string()),
            }
        }

        if self.active.is_none() && control_error.is_none() {
            match missing_checkpoint(&self.root) {
                Ok(Some((instance, id))) => self.fetch_checkpoint(assignment.session, instance, id),
                Ok(None) => {}
                Err(error) => self.download_error = Some(error.report().to_string()),
            }
        }

        if self.active.is_none() && control_error.is_none() {
            match WorkerJournal::open(&self.root.worker_db())
                .and_then(|journal| journal.list_checkpoint_exports())
            {
                Ok(exports) => {
                    if let Some(record) = exports.into_iter().next() {
                        self.export(assignment.session, record.id);
                    }
                }
                Err(error) => self.download_error = Some(Error::from(error).report().to_string()),
            }
        }

        if self.active.is_none() && control_error.is_none() {
            match WorkerJournal::open(&self.root.worker_db())
                .and_then(|journal| journal.list_template_captures())
            {
                Ok(captures) => {
                    if let Some(record) = captures.into_iter().next() {
                        self.capture(assignment.session, record);
                    }
                }
                Err(error) => self.download_error = Some(Error::from(error).report().to_string()),
            }
        }

        if self.active.is_none() && control_error.is_none() {
            match WorkerJournal::open(&self.root.worker_db()).and_then(|journal| {
                Ok((
                    journal.list_volume_exports()?,
                    journal.list_volume_imports()?,
                    journal.list_volume_backups()?,
                ))
            }) {
                Ok((exports, imports, backups)) => {
                    if let Some(volume) = exports.into_iter().next() {
                        self.export_volume(assignment.session, volume);
                    } else if let Some(volume) = imports.into_iter().next() {
                        self.import_volume(assignment.session, volume);
                    } else if let Some(volume) = backups.into_iter().next() {
                        self.back_up_volume(assignment.session, volume);
                    }
                }
                Err(error) => self.download_error = Some(Error::from(error).report().to_string()),
            }
        }

        self.prune().await;
        if let Err(error) = self.sweep_bundles() {
            self.download_error = Some(error.report().to_string());
        }

        self.report(control_error);
    }

    async fn reset(&mut self) {
        self.running.shutdown().await;
        self.active = None;
    }
}

async fn poll(
    root: &Path,
    session: WorkerSession,
    image: ImageRequest,
    volumes: bool,
) -> Result<Option<Image>> {
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    let observation = journal.list_execution_observations()?.into_iter().next();
    let (application, management_image) = if image == ImageRequest::Busy {
        (None, None)
    } else {
        let application = missing_application_image(root, &journal)?;
        let helper = missing_management_image(root, &journal)?
            .filter(|_| image == ImageRequest::Management || application.is_none());
        (application, helper)
    };
    let request = WorkerPoll {
        volumes: volumes.then(|| journal.volume_report()).transpose()?,
        management_image,
        session,
        receipt: journal.get_execution_receipt()?,
        observation: observation.clone(),
        image: if management_image.is_some() {
            None
        } else {
            application
        },
    };
    let member = load_membership(root, Role::Worker)?;
    let reply: Polled = capsid_cluster_protocol::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::Execution,
        &request,
    )
    .await?;
    if reply.session != session {
        return Err(Error::invalid(
            "execution reply belongs to another worker session",
        ));
    }

    if let Some(snapshot) = &reply.volumes {
        journal.accept_volumes(session, snapshot)?;
    }

    if let Some(networks) = &reply.private_networks {
        let path = root.join("private-networks.json");
        if capsid_host::read_json::<Vec<Network>>(&path).ok().as_ref() != Some(networks) {
            capsid_host::atomic_json(&path, networks)?;
        }
    }

    if let Some(ack) = &reply.acknowledged {
        if !observation.as_ref().is_some_and(|o| {
            o.instance.id == ack.instance
                && o.instance.attempt == ack.attempt
                && o.sequence == ack.sequence
        }) {
            return Err(Error::invalid(
                "controller acknowledged a different execution observation",
            ));
        }

        journal.acknowledge_execution(ack.instance, ack.attempt, ack.sequence)?;
    }

    if let Some(delivery) = &reply.delivery {
        if delivery.session != session || session.cluster != member.cluster.id {
            return Err(Error::invalid(
                "execution command belongs to another worker session",
            ));
        }

        journal.accept_execution(delivery)?;
    }

    if let Some(image) = &reply.image {
        check_image_ownership(&journal, image)?;
    }
    Ok(reply.image)
}

fn prepared(root: &Path, image: &ContentDigest) -> bool {
    root.image(image).manifest().is_file()
}

fn missing_application_image(root: &Path, journal: &WorkerJournal) -> Result<Option<InstanceId>> {
    Ok(journal
        .list_execution_instances()?
        .into_iter()
        .find(|instance| {
            instance.desired == DesiredState::Running && !prepared(root, &instance.spec.image)
        })
        .map(|instance| instance.id))
}

fn missing_management_image(root: &Path, journal: &WorkerJournal) -> Result<Option<AttemptId>> {
    for intent in journal.list_management_intents()? {
        if intent.desired == Desired::Open
            && intent
                .runtime_image
                .as_ref()
                .is_some_and(|image| !prepared(root, image))
            && wanted(journal, intent.instance, Some(intent.id))?
        {
            return Ok(Some(intent.id));
        }
    }
    Ok(None)
}

fn missing_bundle(root: &Path) -> Result<Option<(InstanceId, ContentDigest)>> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    Ok(journal
        .list_execution_instances()?
        .into_iter()
        .filter(|instance| instance.desired == DesiredState::Running)
        .find_map(|instance| {
            instance
                .spec
                .bundles
                .iter()
                .find(|mount| !root.bundle(&mount.bundle).is_file())
                .map(|mount| (instance.id, mount.bundle.clone()))
        }))
}

fn missing_template(root: &Path) -> Result<Option<(InstanceId, Disk)>> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    Ok(journal
        .list_execution_instances()?
        .into_iter()
        .filter(|instance| instance.desired == DesiredState::Running)
        .find_map(|instance| {
            instance
                .spec
                .template
                .filter(|disk| !transfer::present(root, disk.id))
                .map(|disk| (instance.id, disk))
        }))
}

async fn fetch_template(
    root: &Path,
    session: WorkerSession,
    instance: InstanceId,
    disk: &Disk,
) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let request = |part, offset| {
        Artifact::Template(TemplateChunk {
            session,
            instance,
            template: disk.id,
            part,
            offset,
        })
    };
    let fetch = |part, offset| {
        let request = request(part, offset);
        async move {
            capsid_cluster_protocol::request_bytes(
                root,
                &member.cluster,
                Some(member.credentials()),
                Route::Artifact,
                &request,
            )
            .await
        }
    };
    let manifest = fetch(Part::Manifest, 0).await?;
    let receiver = tokio::task::block_in_place(|| {
        transfer::Receiver::create(root, &transfer::Expected::Instance(disk), manifest)
    })?;
    receiver.pull(fetch).await
}

fn missing_checkpoint(root: &Path) -> Result<Option<(InstanceId, CheckpointId)>> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    Ok(journal
        .list_restore_sources()?
        .into_iter()
        // An attempt that has launched no longer reads its restore source,
        // which may since have been removed.
        .find(|(instance, source)| {
            instance.desired == DesiredState::Running
                && matches!(instance.observed, ObservedState::Pending { .. })
                && !checkpoints::present(root, source.checkpoint)
        })
        .map(|(instance, source)| (instance.id, source.checkpoint)))
}

// A restore on another worker than the checkpoint's source waits here until
// the controllers hold the export.
async fn fetch_checkpoint(
    root: &Path,
    session: WorkerSession,
    instance: InstanceId,
    id: CheckpointId,
) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let fetched = checkpoints::fetch(root, id, None, true, |part, offset| {
        let request = Artifact::Checkpoint(CheckpointChunk {
            session,
            instance,
            checkpoint: id,
            part,
            offset,
        });
        async move {
            capsid_cluster_protocol::request_bytes(
                root,
                &member.cluster,
                Some(member.credentials()),
                Route::Artifact,
                &request,
            )
            .await
        }
    })
    .await;
    match fetched {
        Err(error) if error.category() == capsid_model::Category::Busy => Ok(()),
        result => result,
    }
}

async fn upload(
    root: &Path,
    member: &Membership,
    session: WorkerSession,
    subject: Subject,
    step: Step,
) -> Result<bool> {
    let request = Upload {
        session,
        subject,
        step,
    };
    capsid_cluster_protocol::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::Upload,
        &request,
    )
    .await
}

async fn export(root: &Path, session: WorkerSession, id: CheckpointId) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let subject = Subject::Checkpoint { id };
    checkpoints::upload(root, id, |step| {
        upload(root, member, session, subject, step)
    })
    .await
}

// Captures a template from a stopped instance this worker ran and sends it
// to the controllers; a capture that cannot succeed fails the template.
async fn capture_template(root: &Path, session: WorkerSession, record: &Template) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let subject = Subject::Template { id: record.id };
    match tokio::task::block_in_place(|| files::capture(root, record)) {
        Ok(_) => {
            transfer::upload(root, record.id, |step| {
                upload(root, member, session, subject, step)
            })
            .await
        }
        Err(error) if error.category() == capsid_model::Category::Busy => Err(error),
        Err(error) => {
            let reason = reason::of(&error);
            upload(root, member, session, subject, Step::Fail { reason }).await?;
            Err(error)
        }
    }
}

async fn export_volume(root: &Path, session: WorkerSession, volume: &Volume) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let subject = Subject::Volume { id: volume.id };
    volumes::upload(root, volume, |step| {
        upload(root, member, session, subject, step)
    })
    .await
}

// Captures a consistent copy of a volume and sends it to the controllers. A
// volume that a starting or stopping instance holds is retried; one that
// cannot be captured fails the backup.
async fn back_up_volume(root: &Path, session: WorkerSession, volume: &Volume) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let backup = volume
        .backup
        .ok_or_else(|| Error::internal("the volume has no pending backup"))?;
    let subject = Subject::Backup { id: backup };
    let captured = if volumes::captured(root, backup) {
        Ok(())
    } else {
        volume_backup::capture(root, volume, backup).await
    };
    match captured {
        Ok(()) => {
            volumes::upload_backup(root, volume, backup, |step| {
                upload(root, member, session, subject, step)
            })
            .await
        }
        Err(error) if error.category() == capsid_model::Category::Busy => Err(error),
        Err(error) => {
            let reason = reason::of(&error);
            upload(root, member, session, subject, Step::Fail { reason }).await?;
            Err(error)
        }
    }
}

// Copies the data of the volume a new allocation moves from. The controller
// answers Busy until the old worker exported it; data that cannot match
// fails the allocation.
async fn import_volume(root: &Path, session: WorkerSession, volume: &Volume) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let imported = volumes::import(root, volume, |part, offset| {
        let request = Artifact::Volume(VolumeChunk {
            session,
            volume: volume.id,
            part,
            offset,
        });
        async move {
            capsid_cluster_protocol::request_bytes(
                root,
                &member.cluster,
                Some(member.credentials()),
                Route::Artifact,
                &request,
            )
            .await
        }
    })
    .await;
    match imported {
        Err(error) if error.category() == capsid_model::Category::Busy => Ok(()),
        Err(error) if error.category() == capsid_model::Category::InvalidInput => {
            let failed = volume_directory(root, volume.id).join("failed.json");
            tokio::task::block_in_place(|| capsid_host::atomic_json(&failed, &reason::of(&error)))?;
            Err(error)
        }
        result => result,
    }
}

async fn fetch_bundle(
    root: &Path,
    session: WorkerSession,
    instance: InstanceId,
    id: &ContentDigest,
) -> Result<()> {
    let mut stream = Vec::new();
    loop {
        let member = load_membership(root, Role::Worker)?;
        let request = Artifact::Bundle(BundleChunk {
            session,
            instance,
            bundle: id.clone(),
            offset: stream.len() as u64,
        });
        let bytes = capsid_cluster_protocol::request_bytes(
            root,
            &member.cluster,
            Some(member.credentials()),
            Route::Artifact,
            &request,
        )
        .await?;
        let last = bytes.len() < CHUNK_BYTES;
        stream.extend_from_slice(&bytes);
        if stream.len() as u64 > bundle::MAX_STREAM_BYTES {
            return Err(Error::quota("bundle stream exceeds its bound"));
        }

        if last {
            break;
        }
    }

    tokio::task::block_in_place(|| bundle::store(root, id, &mut stream.as_slice()))?;
    Ok(())
}

fn check_image_ownership(journal: &WorkerJournal, image: &Image) -> Result<()> {
    let expected = if let Some(id) = image.management {
        journal
            .list_management_intents()?
            .into_iter()
            .find(|intent| intent.id == id && intent.instance == image.instance)
            .and_then(|intent| intent.runtime_image)
    } else {
        Some(journal.find_execution_instance(image.instance)?.spec.image)
    };
    if expected.as_ref() != Some(&image.id) || !wanted(journal, image.instance, image.management)? {
        return Err(Error::denied(
            "artifact reply is outside accepted worker image ownership",
        ));
    }
    Ok(())
}

async fn install(root: &Path, session: WorkerSession, image: &Image) -> Result<()> {
    let id = &image.id;
    let manifest = &image.manifest;
    let objects = image::transfer_objects(id, manifest)?;
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    // The agent uses a multi-thread executor. Keep blocking work inside this
    // task so cancellation joins the cache lease owner after publication ends.
    let writer = tokio::task::block_in_place(|| {
        cache.reserve(
            transfer,
            objects.clone(),
            Some(ManifestSpec {
                digest: id.clone(),
                bytes: manifest.len() as u64,
            }),
            WriterKind::Transfer,
        )
    })?;
    for object in &objects {
        let existing = root.artifact(&object.digest);
        let cached = tokio::task::block_in_place(|| -> Result<bool> {
            Ok(existing.is_file()
                && existing.metadata()?.len() == object.bytes
                && image::file_digest(&existing)? == object.digest)
        })?;
        if cached {
            continue;
        }

        let mut staging = tokio::task::block_in_place(|| -> Result<_> {
            Ok(tempfile::NamedTempFile::new_in(writer.staging()?)?)
        })?;
        let mut offset = 0;
        while offset < object.bytes {
            let member = load_membership(root, Role::Worker)?;
            let request = Artifact::Image(Asset {
                management: image.management,
                session,
                instance: image.instance,
                image: id.clone(),
                digest: object.digest.clone(),
                offset,
            });
            let bytes = capsid_cluster_protocol::request_bytes(
                root,
                &member.cluster,
                Some(member.credentials()),
                Route::Artifact,
                &request,
            )
            .await?;
            let expected = (object.bytes - offset).min(CHUNK_BYTES as u64) as usize;
            if bytes.len() != expected {
                return Err(Error::invalid(
                    "artifact chunk length differs from its manifest",
                ));
            }

            tokio::task::block_in_place(|| staging.write_all(&bytes))?;
            offset += bytes.len() as u64;
        }

        tokio::task::block_in_place(|| -> Result<()> {
            staging.as_file().sync_all()?;
            writer.publish(object, staging.path())
        })?;
    }
    tokio::task::block_in_place(|| -> Result<()> {
        image::import_manifest(root, id, manifest, &writer)?;
        writer.finish()?;
        cache.lock()?.consume(transfer)?;
        Ok(())
    })
}

fn wanted(
    journal: &WorkerJournal,
    instance: InstanceId,
    management: Option<AttemptId>,
) -> Result<bool> {
    let Some(id) = management else {
        return Ok(journal.find_execution_instance(instance)?.desired == DesiredState::Running);
    };
    let Some(intent) = journal
        .list_management_intents()?
        .into_iter()
        .find(|intent| intent.id == id && intent.instance == instance)
    else {
        return Ok(false);
    };
    Ok(intent.desired == Desired::Open
        && UnixMillis::now() < intent.expires_at
        && journal
            .list_management_observations(instance)?
            .iter()
            .any(|observation| observation.id == id && !observation.state.terminated()))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    type TestResult<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cached_image_verification_allows_heartbeats_on_a_single_executor_worker()
    -> TestResult {
        let root = tempfile::tempdir()?;
        let image = tokio::task::block_in_place(|| -> Result<Image> {
            ArtifactCache::configure(root.path(), None)?;
            std::fs::create_dir_all(root.path().artifacts())?;
            std::fs::create_dir_all(root.path().images())?;
            let temporary = tempfile::NamedTempFile::new_in(root.path())?;
            temporary.as_file().set_len(16 * 1024 * 1024)?;
            let digest = image::file_digest(temporary.path())?;
            let artifact = root.path().artifact(&digest);
            std::fs::rename(temporary.path(), &artifact)?;
            let manifest =
                image::test_manifest(digest.hex(), &digest, 16 * 1024 * 1024, "/bin/true");
            let id = ContentDigest::of(&manifest);
            let directory = root.path().image(&id);
            std::fs::create_dir(&directory)?;
            std::fs::hard_link(artifact, directory.join(digest.hex()))?;
            std::fs::write(directory.manifest(), &manifest)?;
            Ok(Image {
                management: None,
                instance: InstanceId::new(),
                id,
                manifest,
            })
        })?;
        let ticks = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&ticks);
        let heartbeat = tokio::spawn(async move {
            loop {
                count.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        let directory = root.path().to_owned();
        let installation = tokio::spawn(async move {
            let before = ticks.load(Ordering::Relaxed);
            install(
                &directory,
                WorkerSession {
                    cluster: capsid_model::ClusterId::new(),
                    node: capsid_model::NodeId::new(),
                    agent: capsid_model::AgentTag {
                        id: capsid_model::AgentId::new(),
                        generation: std::num::NonZeroU64::MIN,
                    },
                    controller_epoch: std::num::NonZeroU64::MIN,
                },
                &image,
            )
            .await?;
            Ok::<_, Error>(ticks.load(Ordering::Relaxed) - before)
        });
        let progressed = installation.await?;
        heartbeat.abort();
        let _ = heartbeat.await;
        assert!(
            progressed? > 0,
            "image verification starved the heartbeat task"
        );
        Ok(())
    }
}
