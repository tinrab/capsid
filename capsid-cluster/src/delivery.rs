use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_artifact::ArtifactCache;
use capsid_bundle as bundle;
use capsid_checkpoint::transfer as checkpoints;
use capsid_cluster_protocol::Route;
use capsid_core::{ErrorReport, diagnostic::Repeated, sync, throttle::Every};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::Membership;
use capsid_membership::load_membership;
use capsid_model::{
    AttemptId, CheckpointId, DesiredState, InstanceId, ObservedState,
    cluster::{Role, WorkerSession},
    management::Desired,
    private_network::Network,
    time::UnixMillis,
    volume::Volume,
};
use capsid_protocol::{ContentDigest, reason};
use capsid_supervisor::snapshot;
use capsid_transfer::{Retention, Step};
use capsid_volume::{backup as volume_backup, transfer as volumes};
use capsid_worker_journal::WorkerJournal;
use tokio::task::{self, JoinSet};

use crate::{
    artifacts,
    dispatch::{
        Artifact, Asset, BundleChunk, CheckpointChunk, Image, Polled, Subject, Upload, VolumeChunk,
        WorkerPoll,
    },
    polling::{SessionPoller, SessionWork},
    private_services::RouteTable,
};

const POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Assignment {
    pub session: WorkerSession,
    pub volumes: bool,
}

// The instance a download is for, and the management grant if it is for one;
// the download stops once neither is wanted.
type Wanted = (InstanceId, Option<AttemptId>);

// One kind of transfer, which runs one at a time. Kinds have lanes of their
// own, so an upload never waits for a download that waits for another worker.
#[derive(Default)]
struct Lane {
    running: JoinSet<Result<()>>,
    wanted: Option<Wanted>,
    error: Option<String>,
}

impl Lane {
    fn idle(&self) -> bool {
        self.running.is_empty()
    }

    fn collect(&mut self) {
        while let Some(result) = self.running.try_join_next() {
            self.wanted = None;
            self.fail(result.map_err(Error::from).flatten().err());
        }
    }

    fn fail(&mut self, error: Option<Error>) {
        self.error = error.map(|error| error.report().to_string());
    }

    fn start(
        &mut self,
        wanted: Option<Wanted>,
        work: impl Future<Output = Result<()>> + Send + 'static,
    ) {
        self.wanted = wanted;
        self.running.spawn(work);
    }

    async fn stop(&mut self) {
        self.running.shutdown().await;
        self.wanted = None;
    }

    // Stops a download whose instance or management grant is no longer wanted.
    async fn prune(&mut self, root: &StateRoot) {
        let Some((instance, management)) = self.wanted else {
            return;
        };
        let wanted = WorkerJournal::open(&root.worker_db())
            .map_err(Error::from)
            .and_then(|journal| wanted(&journal, instance, management));
        if !matches!(wanted, Ok(true)) {
            self.stop().await;
            self.error = None;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ImageRequest {
    Busy,
    Application,
    Management,
}

pub(crate) struct Delivery {
    poller: SessionPoller<Assignment>,
    error: Arc<Mutex<Repeated>>,
}

impl Delivery {
    pub(crate) fn start(root: StateRoot, beside_controller: bool) -> Result<Self> {
        ArtifactCache::create(&root, None)?;
        let error = Arc::new(Mutex::new(Repeated::default()));
        let work = Transfers {
            root,
            beside_controller,
            swept: Every::new(bundle::SWEEP_INTERVAL),
            images: Lane::default(),
            prefer: ImageRequest::Application,
            restores: Lane::default(),
            restored: None,
            exports: Lane::default(),
            volumes: Lane::default(),
            routes_error: None,
            error: Arc::clone(&error),
        };
        let poller = SessionPoller::start("worker execution poll", POLL_INTERVAL, work);
        Ok(Self { poller, error })
    }

    pub(crate) fn update(&self, assignment: Option<Assignment>) {
        self.poller.update(assignment);
    }

    pub(crate) fn error(&self) -> Option<String> {
        sync::lock(&self.error).last().map(str::to_owned)
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.poller.shutdown().await
    }
}

struct Transfers {
    root: StateRoot,
    // The controller on this host keeps bundles that no instance here uses,
    // and sweeps them itself.
    beside_controller: bool,
    swept: Every,
    // Images and code bundles.
    images: Lane,
    prefer: ImageRequest,
    // Checkpoints that instances here restore from, and the one tried last.
    restores: Lane,
    restored: Option<CheckpointId>,
    // Checkpoints that others restore from.
    exports: Lane,
    volumes: Lane,
    routes_error: Option<String>,
    error: Arc<Mutex<Repeated>>,
}

impl Transfers {
    fn lanes(&mut self) -> [&mut Lane; 4] {
        [
            &mut self.images,
            &mut self.restores,
            &mut self.exports,
            &mut self.volumes,
        ]
    }

    fn install(&mut self, session: WorkerSession, image: Image) {
        self.prefer = if image.management.is_none() {
            ImageRequest::Management
        } else {
            ImageRequest::Application
        };
        let root = self.root.clone();
        self.images
            .start(Some((image.instance, image.management)), async move {
                install(&root, session, &image).await
            });
    }

    fn fetch_bundle(&mut self, session: WorkerSession) -> Result<()> {
        if let Some((instance, id)) = missing_bundle(&self.root)? {
            let root = self.root.clone();
            self.images.start(Some((instance, None)), async move {
                fetch_bundle(&root, session, instance, &id).await
            });
        }
        Ok(())
    }

    // One whose source has not exported it yet is tried again after the others.
    fn restore(&mut self, session: WorkerSession) -> Result<()> {
        let missing = missing_checkpoints(&self.root)?;
        let after = missing
            .iter()
            .position(|(_, id)| Some(*id) == self.restored)
            .map_or(0, |last| last + 1);
        if let Some((instance, id)) = missing.get(after).or(missing.first()).copied() {
            self.restored = Some(id);
            let root = self.root.clone();
            self.restores.start(Some((instance, None)), async move {
                fetch_checkpoint(&root, session, instance, id).await
            });
        }
        Ok(())
    }

    fn export(&mut self, session: WorkerSession) -> Result<()> {
        let exports = WorkerJournal::open(&self.root.worker_db())?.list_checkpoint_exports()?;
        if let Some(record) = exports.into_iter().next() {
            let root = self.root.clone();
            self.exports
                .start(None, async move { export(&root, session, record.id).await });
        }
        Ok(())
    }

    fn move_volume(&mut self, session: WorkerSession) -> Result<()> {
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        let root = self.root.clone();
        if let Some(volume) = journal.list_volume_exports()?.into_iter().next() {
            self.volumes.start(
                None,
                async move { export_volume(&root, session, &volume).await },
            );
        } else if let Some(volume) = journal.list_volume_imports()?.into_iter().next() {
            self.volumes.start(
                None,
                async move { import_volume(&root, session, &volume).await },
            );
        } else if let Some(volume) = journal.list_volume_backups()?.into_iter().next() {
            self.volumes.start(None, async move {
                back_up_volume(&root, session, &volume).await
            });
        }
        Ok(())
    }

    fn sweep(&mut self) -> Result<()> {
        if !self.swept.due() {
            return Ok(());
        }

        let journal = WorkerJournal::open(&self.root.worker_db())?;
        if !self.beside_controller {
            let referenced = journal
                .list_execution_instances()?
                .into_iter()
                .flat_map(|instance| instance.spec.bundles)
                .map(|mount| mount.bundle)
                .collect();
            bundle::sweep(&self.root, &referenced)?;
        }

        let restores = journal
            .list_restore_sources()?
            .into_iter()
            .map(|(_, source)| source.checkpoint)
            .collect();
        checkpoints::sweep(&self.root, &restores)?;
        snapshot::sweep(&self.root)?;
        Ok(())
    }

    fn start_idle(&mut self, session: WorkerSession) {
        if self.images.idle()
            && let Err(error) = self.fetch_bundle(session)
        {
            self.images.fail(Some(error));
        }

        if self.restores.idle()
            && let Err(error) = self.restore(session)
        {
            self.restores.fail(Some(error));
        }

        if self.exports.idle()
            && let Err(error) = self.export(session)
        {
            self.exports.fail(Some(error));
        }

        if self.volumes.idle()
            && let Err(error) = self.move_volume(session)
        {
            self.volumes.fail(Some(error));
        }
    }

    fn report(&mut self, control_error: Option<String>) {
        let error = control_error
            .or_else(|| self.lanes().into_iter().find_map(|lane| lane.error.clone()))
            .or_else(|| self.routes_error.clone())
            .map(|error| reason::truncate(&error));
        sync::lock(&self.error).update("worker execution poll", error);
    }
}

impl SessionWork<Assignment> for Transfers {
    async fn poll(&mut self, assignment: Assignment) {
        for lane in self.lanes() {
            lane.collect();
        }

        let session = assignment.session;
        let image = if self.images.idle() {
            self.prefer
        } else {
            ImageRequest::Busy
        };
        let control_error = match poll(&self.root, session, image, assignment.volumes).await {
            Ok(polled) => {
                self.routes_error = polled.routes_error;
                if let Some(image) = polled.image
                    && self.images.idle()
                {
                    self.install(session, image);
                }

                self.start_idle(session);
                None
            }
            Err(error) => Some(error.report().to_string()),
        };
        let root = self.root.clone();
        for lane in self.lanes() {
            lane.prune(&root).await;
        }

        if let Err(error) = self.sweep() {
            self.images.fail(Some(error));
        }

        self.report(control_error);
    }

    async fn reset(&mut self) {
        for lane in self.lanes() {
            lane.stop().await;
        }
    }
}

// What a poll leaves for the transfers.
struct Answer {
    image: Option<Image>,
    routes_error: Option<String>,
}

async fn poll(
    root: &StateRoot,
    session: WorkerSession,
    image: ImageRequest,
    volumes: bool,
) -> Result<Answer> {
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
        private_routes: RouteTable::load(root)?
            .map(|routes| routes.digest())
            .transpose()?,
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
    let reply: Polled =
        capsid_cluster_protocol::call(root, &member.cluster, Some(member.credentials()), &request)
            .await?;
    if reply.session != session {
        return Err(Error::invalid(
            "execution reply belongs to another worker session",
        ));
    }

    if let Some(snapshot) = &reply.volumes {
        journal.accept_volumes(session, snapshot)?;
    }

    for stray in &reply.strays {
        journal.stop_unknown_execution(*stray)?;
    }

    if reply.resend {
        journal.resend_observations()?;
    }

    if let Some(networks) = &reply.private_networks {
        let path = root.private_networks();
        if capsid_host::read_json::<Vec<Network>>(&path).ok().as_ref() != Some(networks) {
            capsid_host::atomic_json(&path, networks)?;
        }
    }

    if let Some(routes) = &reply.private_routes {
        routes.store(root)?;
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
    Ok(Answer {
        image: reply.image,
        routes_error: reply.private_routes_error,
    })
}

fn prepared(root: &StateRoot, image: &ContentDigest) -> bool {
    root.image(image).manifest().is_file()
}

fn missing_application_image(
    root: &StateRoot,
    journal: &WorkerJournal,
) -> Result<Option<InstanceId>> {
    Ok(journal
        .list_execution_instances()?
        .into_iter()
        .find(|instance| {
            instance.desired == DesiredState::Running && !prepared(root, &instance.spec.image)
        })
        .map(|instance| instance.id))
}

fn missing_management_image(
    root: &StateRoot,
    journal: &WorkerJournal,
) -> Result<Option<AttemptId>> {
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

fn missing_bundle(root: &StateRoot) -> Result<Option<(InstanceId, ContentDigest)>> {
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

fn missing_checkpoints(root: &StateRoot) -> Result<Vec<(InstanceId, CheckpointId)>> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    Ok(journal
        .list_restore_sources()?
        .into_iter()
        // An attempt that has launched no longer reads its restore source,
        // which may since have been removed.
        .filter(|(instance, source)| {
            instance.desired == DesiredState::Running
                && matches!(instance.observed, ObservedState::Pending { .. })
                && !checkpoints::present(root, source.checkpoint)
        })
        .map(|(instance, source)| (instance.id, source.checkpoint))
        .collect())
}

// A restore on another worker than the checkpoint's source waits here until
// the controllers hold the export.
async fn fetch_checkpoint(
    root: &StateRoot,
    session: WorkerSession,
    instance: InstanceId,
    id: CheckpointId,
) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let fetched = checkpoints::fetch(root, id, None, Retention::Sweep, |part, offset| {
        let request = Artifact::Checkpoint(CheckpointChunk {
            session,
            instance,
            checkpoint: id,
            part,
            offset,
        });
        async move { request_artifact(root, member, &request).await }
    })
    .await;
    match fetched {
        Err(error) if error.category() == capsid_core::Category::Busy => Ok(()),
        result => result,
    }
}

async fn upload(
    root: &StateRoot,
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
    capsid_cluster_protocol::call(root, &member.cluster, Some(member.credentials()), &request).await
}

async fn export(root: &StateRoot, session: WorkerSession, id: CheckpointId) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let subject = Subject::Checkpoint { id };
    checkpoints::upload(root, id, |step| {
        upload(root, member, session, subject, step)
    })
    .await
}

async fn export_volume(root: &StateRoot, session: WorkerSession, volume: &Volume) -> Result<()> {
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
async fn back_up_volume(root: &StateRoot, session: WorkerSession, volume: &Volume) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let backup = volume
        .backup
        .ok_or_else(|| Error::internal("the volume has no pending backup"))?;
    let subject = Subject::Backup { id: backup };
    let captured = if volume_backup::captured(root, backup) {
        Ok(())
    } else {
        task::block_in_place(|| volume_backup::capture(root, volume, backup))
    };
    match captured {
        Ok(()) => {
            volume_backup::upload(root, volume, backup, |step| {
                upload(root, member, session, subject, step)
            })
            .await
        }
        Err(error) if error.category() == capsid_core::Category::Busy => Err(error),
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
async fn import_volume(root: &StateRoot, session: WorkerSession, volume: &Volume) -> Result<()> {
    let member = &load_membership(root, Role::Worker)?;
    let imported = volumes::import(root, volume, |part, offset| {
        let request = Artifact::Volume(VolumeChunk {
            session,
            volume: volume.id,
            part,
            offset,
        });
        async move { request_artifact(root, member, &request).await }
    })
    .await;
    match imported {
        Err(error) if error.category() == capsid_core::Category::Busy => Ok(()),
        Err(error) if error.category() == capsid_core::Category::InvalidInput => {
            task::block_in_place(|| volumes::fail_import(root, volume.id, &error))?;
            Err(error)
        }
        result => result,
    }
}

async fn fetch_bundle(
    root: &StateRoot,
    session: WorkerSession,
    instance: InstanceId,
    id: &ContentDigest,
) -> Result<()> {
    artifacts::fetch_bundle(root, id, |offset| {
        let request = Artifact::Bundle(BundleChunk {
            session,
            instance,
            bundle: id.clone(),
            offset,
        });
        async move {
            // A cached image or bundle requests nothing and needs no membership.
            let member = load_membership(root, Role::Worker)?;
            request_artifact(root, &member, &request).await
        }
    })
    .await
}

async fn request_artifact(
    root: &StateRoot,
    member: &Membership,
    request: &Artifact,
) -> Result<Vec<u8>> {
    capsid_cluster_protocol::request_bytes(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::Artifact,
        request,
    )
    .await
}

fn check_image_ownership(journal: &WorkerJournal, image: &Image) -> Result<()> {
    let expected = if let Some(id) = image.management {
        journal
            .get_management_intent(id)?
            .filter(|intent| intent.instance == image.instance)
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

async fn install(root: &StateRoot, session: WorkerSession, image: &Image) -> Result<()> {
    artifacts::fetch_image(root, &image.id, &image.manifest, |object, offset| {
        let request = Artifact::Image(Asset {
            management: image.management,
            session,
            instance: image.instance,
            image: image.id.clone(),
            digest: object.clone(),
            offset,
        });
        async move {
            // A cached image or bundle requests nothing and needs no membership.
            let member = load_membership(root, Role::Worker)?;
            request_artifact(root, &member, &request).await
        }
    })
    .await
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
        .get_management_intent(id)?
        .filter(|intent| intent.instance == instance)
    else {
        return Ok(false);
    };
    Ok(intent.open_at(UnixMillis::now())
        && journal
            .list_management_observations(instance)?
            .iter()
            .any(|observation| observation.id == id && !observation.state.terminated()))
}

#[cfg(test)]
mod tests {
    use std::{
        fs, num,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use capsid_artifact::{image, testing};
    use capsid_core::testing::Result;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cached_image_verification_allows_heartbeats_on_a_single_executor_worker() -> Result
    {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path());
        let image = task::block_in_place(|| -> Result<Image> {
            ArtifactCache::create(&state, None)?;
            fs::create_dir_all(state.artifacts())?;
            fs::create_dir_all(state.images())?;
            let temporary = tempfile::NamedTempFile::new_in(root.path())?;
            temporary.as_file().set_len(16 * 1024 * 1024)?;
            let digest = image::file_digest(temporary.path())?;
            let artifact = state.artifact(&digest);
            fs::rename(temporary.path(), &artifact)?;
            let manifest = testing::manifest(digest.hex(), &digest, 16 * 1024 * 1024, "/bin/true")?;
            let id = ContentDigest::of(&manifest);
            let directory = state.image(&id);
            fs::create_dir(&directory)?;
            fs::hard_link(artifact, directory.join(digest.hex()))?;
            fs::write(directory.manifest(), &manifest)?;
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
                task::yield_now().await;
            }
        });
        let directory = StateRoot::new(root.path());
        let installation = tokio::spawn(async move {
            let before = ticks.load(Ordering::Relaxed);
            install(
                &directory,
                WorkerSession {
                    cluster: capsid_model::ClusterId::new(),
                    node: capsid_model::NodeId::new(),
                    agent: capsid_model::AgentTag {
                        id: capsid_model::AgentId::new(),
                        generation: num::NonZeroU64::MIN,
                    },
                    controller_epoch: num::NonZeroU64::MIN,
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
