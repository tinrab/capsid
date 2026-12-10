use std::{
    collections::{BTreeSet, HashSet},
    future,
    time::Duration,
};

use capsid_artifact::{ArtifactCache, image::transfer_objects};
use capsid_bundle as bundle;
use capsid_checkpoint::transfer as checkpoints;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_core::{Category, ErrorReport, throttle::Every, units};
use capsid_dataset::{self as dataset, Key, Output};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::{MemberLink, load_membership};
use capsid_model::{
    AttemptId, CheckpointId, DesiredState, InstanceId, ObservedState,
    cluster::{Role, WorkerSession},
    management::Desired,
    time::UnixMillis,
    volume::Volume,
};
use capsid_protocol::{ContentDigest, reason};
use capsid_supervisor::snapshot;
use capsid_transfer::{Retention, Step};
use capsid_volume::{backup as volume_backup, transfer as volumes};
use capsid_worker_journal::WorkerJournal;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use tokio::{
    task::{self, JoinSet},
    time,
};

use crate::{
    artifacts,
    delivery::{Loop, RETRY_INTERVAL, Status},
    dispatch::{
        Artifact, Asset, BundleChunk, CheckpointChunk, DatasetChunk, DatasetStep, DatasetUpload,
        Image, ImageRequest, Subject, Upload, VolumeChunk,
    },
    enrolled::Signals,
    polling::SessionWork,
};

// Work that no signal announced, such as a checkpoint whose source has only
// now exported it, is noticed this late.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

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

    // Waits for the transfer that runs. A failed one is tried again after a
    // while, so its lane stays busy until then.
    async fn join(&mut self) {
        if let Some(result) = self.running.join_next().await {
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
        self.running.spawn(async move {
            let result = work.await;
            if result.is_err() {
                time::sleep(RETRY_INTERVAL).await;
            }
            result
        });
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

// Copies the files that instances here need or that others need from here.
pub(crate) struct Transfers {
    root: StateRoot,
    link: MemberLink,
    signals: Signals,
    status: Status,
    // The controller on this host keeps bundles that no instance here uses,
    // and sweeps them itself.
    beside_controller: bool,
    swept: Every,
    images: Lane,
    // Whether the last image was for an application, so that the next may be
    // for a management grant.
    application: bool,
    bundles: Lane,
    // Versions of datasets that instances here read.
    datasets: Lane,
    // New versions that they wrote, and the one tried last.
    outputs: Lane,
    sent: Option<Output>,
    // Checkpoints that instances here restore from, and the one tried last.
    restores: Lane,
    restored: Option<CheckpointId>,
    // Checkpoints that others restore from.
    exports: Lane,
    volumes: Lane,
}

impl Transfers {
    pub(crate) fn new(
        root: StateRoot,
        link: MemberLink,
        signals: Signals,
        status: Status,
        beside_controller: bool,
    ) -> Self {
        Self {
            root,
            link,
            signals,
            status,
            beside_controller,
            swept: Every::new(bundle::SWEEP_INTERVAL),
            images: Lane::default(),
            application: false,
            bundles: Lane::default(),
            datasets: Lane::default(),
            outputs: Lane::default(),
            sent: None,
            restores: Lane::default(),
            restored: None,
            exports: Lane::default(),
            volumes: Lane::default(),
        }
    }

    fn lanes(&mut self) -> [&mut Lane; 7] {
        [
            &mut self.images,
            &mut self.bundles,
            &mut self.datasets,
            &mut self.outputs,
            &mut self.restores,
            &mut self.exports,
            &mut self.volumes,
        ]
    }

    fn leader(&self, session: WorkerSession) -> Leader {
        Leader {
            root: self.root.clone(),
            link: self.link.clone(),
            session,
            beside_controller: self.beside_controller,
        }
    }

    // Applications and management grants take turns.
    fn fetch_image(&mut self, session: WorkerSession) -> Result<()> {
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        let application =
            missing_application_image(&self.root, &journal)?.map(|instance| (instance, None));
        let management = missing_management_image(&self.root, &journal)?;
        let next = if self.application {
            management.or(application)
        } else {
            application.or(management)
        };
        if let Some((instance, management)) = next {
            self.application = management.is_none();
            let leader = self.leader(session);
            self.images.start(Some((instance, management)), async move {
                leader.fetch_image(instance, management).await
            });
        }
        Ok(())
    }

    fn fetch_bundle(&mut self, session: WorkerSession) -> Result<()> {
        if let Some((instance, id)) = missing_bundle(&self.root)? {
            let leader = self.leader(session);
            self.bundles.start(Some((instance, None)), async move {
                leader.fetch_bundle(instance, &id).await
            });
        }
        Ok(())
    }

    fn fetch_dataset(&mut self, session: WorkerSession) -> Result<()> {
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        if let Some((instance, mib, key)) = missing_dataset(&self.root, &journal)? {
            let leader = self.leader(session);
            self.datasets.start(Some((instance, None)), async move {
                leader.fetch_dataset(instance, mib, &key).await
            });
        }
        Ok(())
    }

    // One that the controller refuses, such as for a full project, is tried again
    // after the others.
    fn send_output(&mut self, session: WorkerSession) -> Result<()> {
        let mut outputs = dataset::outputs(&self.root)?;
        outputs.retain(|output| output.wanted);
        let after = outputs
            .iter()
            .position(|output| Some(output) == self.sent.as_ref())
            .map_or(0, |last| last + 1);
        if let Some(output) = outputs.get(after).or_else(|| outputs.first()).cloned() {
            self.sent = Some(output.clone());
            let leader = self.leader(session);
            self.outputs
                .start(None, async move { leader.send_output(&output).await });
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
        if let Some((instance, id)) = missing.get(after).or_else(|| missing.first()).copied() {
            self.restored = Some(id);
            let leader = self.leader(session);
            self.restores.start(Some((instance, None)), async move {
                leader.fetch_checkpoint(instance, id).await
            });
        }
        Ok(())
    }

    fn export(&mut self, session: WorkerSession) -> Result<()> {
        let exports = WorkerJournal::open(&self.root.worker_db())?.list_checkpoint_exports()?;
        if let Some(record) = exports.into_iter().next() {
            let leader = self.leader(session);
            self.exports
                .start(None, async move { leader.export(record.id).await });
        }
        Ok(())
    }

    fn move_volume(&mut self, session: WorkerSession) -> Result<()> {
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        let leader = self.leader(session);
        if let Some(volume) = journal.list_volume_exports()?.into_iter().next() {
            self.volumes
                .start(None, async move { leader.export_volume(&volume).await });
        } else if let Some(volume) = journal.list_volume_imports()?.into_iter().next() {
            self.volumes
                .start(None, async move { leader.import_volume(&volume).await });
        } else if let Some(volume) = journal.list_volume_backups()?.into_iter().next() {
            self.volumes
                .start(None, async move { leader.back_up_volume(&volume).await });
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

        let attempts = journal
            .list_execution_instances()?
            .into_iter()
            .map(|instance| instance.attempt)
            .collect();
        dataset::retain(&self.root, &attempts)?;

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
            && let Err(error) = self.fetch_image(session)
        {
            self.images.fail(Some(error));
        }

        if self.bundles.idle()
            && let Err(error) = self.fetch_bundle(session)
        {
            self.bundles.fail(Some(error));
        }

        if self.datasets.idle()
            && let Err(error) = self.fetch_dataset(session)
        {
            self.datasets.fail(Some(error));
        }

        if self.outputs.idle()
            && let Err(error) = self.send_output(session)
        {
            self.outputs.fail(Some(error));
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

    // Waits until a transfer ends.
    async fn finished(&mut self) {
        let mut waiting: FuturesUnordered<_> = self
            .lanes()
            .into_iter()
            .filter(|lane| !lane.idle())
            .map(Lane::join)
            .collect();
        if waiting.next().await.is_none() {
            future::pending::<()>().await;
        }
    }
}

impl SessionWork<WorkerSession> for Transfers {
    async fn poll(&mut self, session: WorkerSession) {
        let accepted = self.signals.watch_accepted();
        self.start_idle(session);
        let root = self.root.clone();
        for lane in self.lanes() {
            lane.prune(&root).await;
        }

        if let Err(error) = self.sweep() {
            self.bundles.fail(Some(error));
        }

        let error = self.lanes().into_iter().find_map(|lane| lane.error.clone());
        self.status.set(Loop::Transfers, error);
        tokio::select! {
            () = accepted.wait() => {}
            () = self.finished() => {}
            () = time::sleep(CHECK_INTERVAL) => {}
        }
    }

    async fn reset(&mut self) {
        for lane in self.lanes() {
            lane.stop().await;
        }
    }
}

fn prepared(root: &StateRoot, image: &ContentDigest) -> bool {
    root.image(image).manifest().is_file()
}

// The images that instances here, stopped ones included, start from.
fn used_images(journal: &WorkerJournal) -> Result<HashSet<ContentDigest>> {
    let mut images: HashSet<_> = journal
        .list_execution_instances()?
        .into_iter()
        .filter(|instance| instance.observed != ObservedState::Removed)
        .map(|instance| instance.spec.image)
        .collect();
    images.extend(
        journal
            .list_management_intents()?
            .into_iter()
            .filter_map(|intent| intent.runtime_image),
    );
    Ok(images)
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

fn missing_management_image(root: &StateRoot, journal: &WorkerJournal) -> Result<Option<Wanted>> {
    for intent in journal.list_management_intents()? {
        if intent.desired == Desired::Open
            && intent
                .runtime_image
                .as_ref()
                .is_some_and(|image| !prepared(root, image))
            && wanted(journal, intent.instance, Some(intent.id))?
        {
            return Ok(Some((intent.instance, Some(intent.id))));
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

fn missing_dataset(
    root: &StateRoot,
    journal: &WorkerJournal,
) -> Result<Option<(InstanceId, u64, Key)>> {
    for instance in journal.list_execution_instances()? {
        if instance.desired != DesiredState::Running {
            continue;
        }

        for mount in &instance.spec.datasets {
            if let (Some(key), Some((_, content))) = (Key::of(mount), mount.content())
                && !dataset::holds(root, &key)
            {
                return Ok(Some((instance.id, content.mib, key)));
            }
        }
    }
    Ok(None)
}

// The versions that instances here read, stopped ones included, and those that
// wait to be sent.
fn used_datasets(root: &StateRoot, journal: &WorkerJournal) -> Result<BTreeSet<Key>> {
    let mut used: BTreeSet<_> = journal
        .list_execution_instances()?
        .iter()
        .filter(|instance| instance.observed != ObservedState::Removed)
        .flat_map(|instance| instance.spec.datasets.iter().filter_map(Key::of))
        .collect();
    used.extend(dataset::outputs(root)?.into_iter().map(|output| output.key));
    Ok(used)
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

// The leader of one session, as transfers see it.
struct Leader {
    root: StateRoot,
    link: MemberLink,
    session: WorkerSession,
    beside_controller: bool,
}

impl Leader {
    async fn fetch_image(&self, instance: InstanceId, management: Option<AttemptId>) -> Result<()> {
        let request = ImageRequest {
            session: self.session,
            instance,
            management,
        };
        // The instance may have stopped since.
        let Some(image) = self.link.call(&request).await? else {
            return Ok(());
        };
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        check_image_ownership(&journal, &image)?;
        // A controller on this host prunes the cache they share.
        if !self.beside_controller {
            let objects = transfer_objects(&image.id, &image.manifest)?;
            let keep = used_images(&journal)?;
            let cache = ArtifactCache::open(&self.root);
            task::block_in_place(|| cache.make_room(&keep, &objects))?;
        }
        self.install(&image).await
    }

    async fn install(&self, image: &Image) -> Result<()> {
        artifacts::fetch_image(&self.root, &image.id, &image.manifest, |object, offset| {
            let request = Artifact::Image(Asset {
                management: image.management,
                session: self.session,
                instance: image.instance,
                image: image.id.clone(),
                digest: object.clone(),
                offset,
            });
            async move { self.artifact(&request).await }
        })
        .await
    }

    async fn fetch_bundle(&self, instance: InstanceId, id: &ContentDigest) -> Result<()> {
        artifacts::fetch_bundle(&self.root, id, |offset| {
            let request = Artifact::Bundle(BundleChunk {
                session: self.session,
                instance,
                bundle: id.clone(),
                offset,
            });
            async move { self.artifact(&request).await }
        })
        .await
    }

    fn make_room(&self, bytes: u64) -> Result<()> {
        // A controller on this host keeps every version anyway.
        if self.beside_controller {
            return Ok(());
        }

        let journal = WorkerJournal::open(&self.root.worker_db())?;
        let used = used_datasets(&self.root, &journal)?;
        task::block_in_place(|| dataset::make_room(&self.root, &used, bytes))
    }

    async fn fetch_dataset(&self, instance: InstanceId, mib: u64, key: &Key) -> Result<()> {
        self.make_room(units::mib(mib))?;
        let fetched = dataset::fetch(&self.root, key, |file, offset| {
            let request = Artifact::Dataset(DatasetChunk {
                session: self.session,
                instance,
                version: key.clone(),
                file,
                offset,
            });
            async move { self.artifact(&request).await }
        })
        .await;
        self.unless_busy(fetched).await
    }

    async fn send_output(&self, output: &Output) -> Result<()> {
        let call = |step| DatasetUpload {
            session: self.session,
            output: output.clone(),
            step,
        };
        let sent = async {
            dataset::upload(&self.root, &output.key, CHUNK_BYTES, |file, data| {
                let request = call(DatasetStep::Piece { file, data });
                async move { self.link.call(&request).await }
            })
            .await?;
            self.link.call(&call(DatasetStep::Publish)).await
        }
        .await;
        match sent {
            Ok(_) => {
                dataset::discard(&self.root, output)?;
                // It can be evicted now, and counts as what was used last.
                self.make_room(0)
            }
            // The dataset or the instance is gone. Any other refusal may pass, such
            // as that of a stale session or a full project, but not forever.
            Err(error)
                if error.category() == Category::NotFound
                    || (error.category() == Category::QuotaExceeded
                        && dataset::expired(&self.root, output)?) =>
            {
                dataset::discard(&self.root, output)?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    // A restore on another worker than the checkpoint's source waits here until
    // the controllers hold the export.
    async fn fetch_checkpoint(&self, instance: InstanceId, id: CheckpointId) -> Result<()> {
        let fetched = checkpoints::fetch(&self.root, id, None, Retention::Sweep, |part, offset| {
            let request = Artifact::Checkpoint(CheckpointChunk {
                session: self.session,
                instance,
                checkpoint: id,
                part,
                offset,
            });
            async move { self.artifact(&request).await }
        })
        .await;
        self.unless_busy(fetched).await
    }

    async fn export(&self, id: CheckpointId) -> Result<()> {
        let subject = Subject::Checkpoint { id };
        checkpoints::upload(&self.root, id, |step| self.upload(subject, step)).await
    }

    async fn export_volume(&self, volume: &Volume) -> Result<()> {
        let subject = Subject::Volume { id: volume.id };
        volumes::upload(&self.root, volume, |step| self.upload(subject, step)).await
    }

    // Captures a consistent copy of a volume and sends it to the controllers. A
    // volume that a starting or stopping instance holds is retried; one that
    // cannot be captured fails the backup.
    async fn back_up_volume(&self, volume: &Volume) -> Result<()> {
        let root = &self.root;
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
                volume_backup::upload(root, volume, backup, |step| self.upload(subject, step)).await
            }
            Err(error) if error.category() == Category::Busy => Err(error),
            Err(error) => {
                let reason = reason::of(&error);
                self.upload(subject, Step::Fail { reason }).await?;
                Err(error)
            }
        }
    }

    // Copies the data of the volume a new allocation moves from. The controller
    // answers Busy until the old worker exported it; data that cannot match
    // fails the allocation.
    async fn import_volume(&self, volume: &Volume) -> Result<()> {
        let imported = volumes::import(&self.root, volume, |part, offset| {
            let request = Artifact::Volume(VolumeChunk {
                session: self.session,
                volume: volume.id,
                part,
                offset,
            });
            async move { self.artifact(&request).await }
        })
        .await;
        if let Err(error) = &imported
            && error.category() == Category::InvalidInput
        {
            task::block_in_place(|| volumes::fail_import(&self.root, volume.id, error))?;
        }
        self.unless_busy(imported).await
    }

    // Data that isn't there yet is no failure, and is asked for again later.
    async fn unless_busy(&self, result: Result<()>) -> Result<()> {
        match result {
            Err(error) if error.category() == Category::Busy => {
                time::sleep(RETRY_INTERVAL).await;
                Ok(())
            }
            result => result,
        }
    }

    async fn upload(&self, subject: Subject, step: Step) -> Result<bool> {
        let request = Upload {
            session: self.session,
            subject,
            step,
        };
        self.link.call(&request).await
    }

    async fn artifact(&self, request: &Artifact) -> Result<Vec<u8>> {
        let member = load_membership(&self.root, Role::Worker)?;
        self.link
            .request_bytes(&member, Route::Artifact, request)
            .await
    }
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
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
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
            let leader = Leader {
                link: MemberLink::new(directory.clone(), Role::Worker),
                root: directory,
                beside_controller: false,
                session: WorkerSession {
                    cluster: capsid_model::ClusterId::new(),
                    node: capsid_model::NodeId::new(),
                    agent: capsid_model::AgentTag {
                        id: capsid_model::AgentId::new(),
                        generation: num::NonZeroU64::MIN,
                    },
                    controller_epoch: num::NonZeroU64::MIN,
                },
            };
            leader.install(&image).await?;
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
