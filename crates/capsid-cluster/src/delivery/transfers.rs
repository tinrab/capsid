use std::{
    collections::{BTreeSet, HashMap, HashSet},
    future,
    sync::Arc,
    time::Duration,
};

use capsid_bundle as bundle;
use capsid_checkpoint::{
    opened,
    transfer::{self as checkpoints, lazy},
};
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_core::{Category, ErrorReport, diagnostic, throttle::Every, units};
use capsid_dataset::{self as dataset, Key, Output};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::{MemberLink, load_membership};
use capsid_model::{
    BackupId, CheckpointId, DesiredState, Instance, InstanceId, NodeId, ObservedState, Runtime,
    VolumeId,
    checkpoint::CheckpointRoute,
    cluster::{Role, WorkerSession},
    dataset::Missing,
    image::RuntimeImage,
    volume::{Source, Volume},
};
use capsid_protocol::ContentDigest;
use capsid_supervisor::snapshot;
use capsid_transfer::{Retention, Step};
use capsid_volume::{
    backup::{self as volume_backup, Receiver},
    transfer as volumes,
};
use capsid_worker::WorkerImages;
use capsid_worker_journal::WorkerJournal;
use futures_util::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use tokio::{
    sync::Mutex as AsyncMutex,
    task::{self, JoinSet},
    time,
};

use crate::{
    artifacts,
    checkpoint_reads::HolderReads,
    delivery::{Handles, Loop, RETRY_INTERVAL, Status, TransferOptions},
    dispatch::{
        Artifact, BackupChunk, BackupStep, BackupUpload, BundleChunk, CheckpointChunk,
        DatasetChunk, DatasetStep, DatasetUpload, ImageChunk, ImageRequest, Subject, Upload,
        VolumeChunk,
    },
    polling::SessionWork,
    private_services::RouteTable,
};

// Work that no signal announced, such as a checkpoint whose source has only
// now exported it, is noticed this late.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

// A worker often gets several forks at once, each from its own checkpoint.
const CHECKPOINTS: usize = 4;

// The kinds of transfers. Each has a lane of its own, so an upload never waits
// for a download that waits for another worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Image,
    Bundle,
    // Versions of datasets that instances here read.
    Dataset,
    // New versions that they wrote.
    Output,
    // Checkpoints that instances here restore from.
    Restore,
    // Checkpoints that others restore from.
    Export,
    Volume,
}

impl Kind {
    const ALL: [Self; 7] = [
        Self::Image,
        Self::Bundle,
        Self::Dataset,
        Self::Output,
        Self::Restore,
        Self::Export,
        Self::Volume,
    ];

    // How many of them run at once.
    fn width(self, options: TransferOptions) -> usize {
        match self {
            Self::Image => options.images,
            Self::Restore | Self::Export => CHECKPOINTS,
            _ => 1,
        }
    }
}

// What no other transfer of a kind takes meanwhile.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Object {
    Image(ContentDigest),
    Checkpoint(CheckpointId),
}

struct Transfer {
    // The instance a download is for; it stops once the instance isn't wanted.
    wanted: Option<InstanceId>,

    object: Option<Object>,

    work: BoxFuture<'static, Result<()>>,
}

impl Transfer {
    fn new(
        wanted: Option<InstanceId>,
        work: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Self {
        Self {
            wanted,
            object: None,
            work: work.boxed(),
        }
    }

    fn of(mut self, object: Object) -> Self {
        self.object = Some(object);
        self
    }
}

// Runs transfers of one kind, one at a time.
struct Lane {
    kind: Kind,

    running: JoinSet<Result<()>>,

    wanted: Option<InstanceId>,

    object: Option<Object>,

    error: Option<String>,
}

impl Lane {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            running: JoinSet::new(),
            wanted: None,
            object: None,
            error: None,
        }
    }

    fn idle(&self) -> bool {
        self.running.is_empty()
    }

    // Waits for the transfer that runs. A failed one is tried again after a
    // while, so its lane stays busy until then.
    async fn join(&mut self) {
        if let Some(result) = self.running.join_next().await {
            self.wanted = None;
            self.object = None;
            self.error = result
                .map_err(Error::from)
                .flatten()
                .err()
                .map(|error| error.report().to_string());
        }
    }

    fn start(&mut self, transfer: Transfer) {
        self.wanted = transfer.wanted;
        self.object = transfer.object;
        self.running.spawn(async move {
            let result = transfer.work.await;
            if result.is_err() {
                time::sleep(RETRY_INTERVAL).await;
            }
            result
        });
    }

    async fn stop(&mut self) {
        self.running.shutdown().await;
        self.wanted = None;
        self.object = None;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum VolumeCopy {
    Export,
    Import,
    Backup,
}

// Copies the files that instances here need or that others need from here.
pub(crate) struct Transfers {
    handles: Handles,

    status: Status,

    options: TransferOptions,

    swept: Every,

    lanes: Vec<Lane>,

    // What was tried last: the instance whose image it was, the new version, the
    // checkpoint, and the volume.
    provided: Option<InstanceId>,

    sent: Option<Output>,

    restored: Option<CheckpointId>,

    copied: Option<(VolumeCopy, VolumeId)>,
}

impl Transfers {
    pub(crate) fn new(handles: Handles, status: Status, options: TransferOptions) -> Self {
        Self {
            handles,
            status,
            options,
            swept: Every::new(bundle::SWEEP_INTERVAL),
            lanes: Kind::ALL
                .into_iter()
                .flat_map(|kind| (0..kind.width(options)).map(move |_| Lane::new(kind)))
                .collect(),
            provided: None,
            sent: None,
            restored: None,
            copied: None,
        }
    }

    fn leader(&self, session: WorkerSession) -> Leader {
        Leader {
            root: self.handles.root.clone(),
            link: self.handles.link.clone(),
            images: self.handles.images.clone(),
            session,
            options: self.options,
        }
    }

    // What to transfer next of `kind`, if there is something.
    fn next(
        &mut self,
        kind: Kind,
        journal: &WorkerJournal,
        leader: Leader,
    ) -> Result<Option<Transfer>> {
        let root = &self.handles.root;
        let running: BTreeSet<_> = self
            .lanes
            .iter()
            .filter(|lane| lane.kind == kind)
            .filter_map(|lane| lane.object.clone())
            .collect();
        let waits = |id: &CheckpointId| !running.contains(&Object::Checkpoint(*id));
        Ok(match kind {
            // One that this host has no room for is tried again after the others.
            Kind::Image => {
                let images = &self.handles.images;
                let fetched =
                    |image: &ContentDigest| running.contains(&Object::Image(image.clone()));
                if let Some(instance) = missing_image(images, journal, self.provided, fetched)? {
                    self.provided = Some(instance.id);
                    let image = RuntimeImage::of(&instance.spec);
                    let object = Object::Image(image.image.clone());
                    let fetch = async move { leader.provide_image(&image).await };
                    Some(Transfer::new(Some(instance.id), fetch).of(object))
                } else {
                    // An instance that waits goes before one that may come.
                    images.next_awaited(fetched)?.map(|image| {
                        let object = Object::Image(image.image.clone());
                        let fetch = async move { leader.prepare_image(&image).await };
                        Transfer::new(None, fetch).of(object)
                    })
                }
            }
            Kind::Bundle => missing_bundle(root, journal)?.map(|(instance, id)| {
                Transfer::new(Some(instance), async move {
                    leader.fetch_bundle(instance, &id).await
                })
            }),
            Kind::Dataset => missing_dataset(root, journal)?.map(|(instance, mib, key)| {
                Transfer::new(Some(instance), async move {
                    leader.fetch_dataset(instance, mib, &key).await
                })
            }),
            // One that the controller refuses, such as for a full project, is
            // tried again after the others.
            Kind::Output => {
                let mut outputs = dataset::outputs(root)?;
                outputs.retain(|output| output.wanted);
                let output = after(&outputs, |output| Some(output) == self.sent.as_ref())
                    .next()
                    .cloned();
                self.sent.clone_from(&output);
                output.map(|output| {
                    Transfer::new(None, async move { leader.send_output(&output).await })
                })
            }
            // One whose source has not exported it yet is tried again after
            // the others.
            Kind::Restore => {
                let missing = missing_checkpoints(root, journal)?;
                let next =
                    after(&missing, |(_, id)| Some(*id) == self.restored).find(|(_, id)| waits(id));
                if let Some((instance, id)) = next {
                    let id = *id;
                    self.restored = Some(id);
                    // Only a VM starts before all of its memory has arrived.
                    let lazily = self.options.restores_lazily
                        && instance.spec.runtime == Runtime::Firecracker;
                    let fetch = async move { leader.fetch_checkpoint(id, lazily).await };
                    Some(Transfer::new(Some(instance.id), fetch).of(Object::Checkpoint(id)))
                } else {
                    // A sandbox wakes sooner than another one's copy is needed.
                    let next = unfinished_copies(root)?.into_iter().find(waits);
                    next.map(|id| {
                        let copy = async move { leader.copy_checkpoint(id).await };
                        Transfer::new(None, copy).of(Object::Checkpoint(id))
                    })
                }
            }
            Kind::Export => {
                let exports = journal.list_checkpoint_exports()?.into_iter();
                let next = exports.map(|record| record.id).find(waits);
                next.map(|id| {
                    let export = async move { leader.export(id).await };
                    Transfer::new(None, export).of(Object::Checkpoint(id))
                })
            }
            // One that waits, such as for an instance that stops, is tried again
            // after the others.
            Kind::Volume => {
                let copies: Vec<_> = [
                    (VolumeCopy::Export, journal.list_volume_exports()?),
                    (VolumeCopy::Import, journal.list_volume_imports()?),
                    (VolumeCopy::Backup, journal.list_volume_backups()?),
                ]
                .into_iter()
                .flat_map(|(copy, volumes)| volumes.into_iter().map(move |volume| (copy, volume)))
                .collect();
                let next = after(&copies, |(copy, volume)| {
                    Some((*copy, volume.id)) == self.copied
                })
                .next()
                .cloned();
                self.copied = next.as_ref().map(|(copy, volume)| (*copy, volume.id));
                next.map(|(copy, volume)| {
                    Transfer::new(None, async move {
                        match copy {
                            VolumeCopy::Export => leader.export_volume(&volume).await,
                            VolumeCopy::Import => leader.import_volume(&volume).await,
                            VolumeCopy::Backup => leader.back_up_volume(&volume).await,
                        }
                    })
                })
            }
        })
    }

    // Stops the downloads whose instances are no longer wanted.
    async fn prune(&mut self) -> Result<()> {
        for lane in &mut self.lanes {
            let Some(instance) = lane.wanted else {
                continue;
            };
            if !still_wanted(&self.handles.root, instance)? {
                lane.stop().await;
                lane.error = None;
            }
        }
        Ok(())
    }

    fn start_idle(&mut self, session: WorkerSession) -> Result<()> {
        let journal = WorkerJournal::open(&self.handles.root.worker_db())?;
        for index in 0..self.lanes.len() {
            if !self.lanes[index].idle() {
                continue;
            }

            let next = self.next(self.lanes[index].kind, &journal, self.leader(session));
            let lane = &mut self.lanes[index];
            match next {
                Ok(Some(transfer)) => lane.start(transfer),
                Ok(None) => lane.error = None,
                Err(error) => lane.error = Some(error.report().to_string()),
            }
        }

        if self.swept.due() {
            self.sweep(&journal)?;
        }
        Ok(())
    }

    fn sweep(&self, journal: &WorkerJournal) -> Result<()> {
        let root = &self.handles.root;
        let instances = journal.list_execution_instances()?;
        let attempts = instances.iter().map(|instance| instance.attempt).collect();
        if !self.options.beside_controller {
            let referenced = instances
                .into_iter()
                .flat_map(|instance| instance.spec.bundles)
                .map(|mount| mount.bundle)
                .collect();
            bundle::sweep(root, &referenced)?;
        }

        dataset::retain(root, &attempts)?;

        if let Some(copies) = kept_copies(root)? {
            let restores = journal
                .list_restore_sources()?
                .into_iter()
                .map(|(_, source)| source.checkpoint)
                .chain(copies)
                .collect();
            checkpoints::sweep(root, &restores)?;
        }

        opened::sweep(root)?;
        snapshot::sweep(root)?;
        self.handles.images.sweep()
    }

    // Waits until a transfer ends.
    async fn finished(&mut self) {
        let mut waiting: FuturesUnordered<_> = self
            .lanes
            .iter_mut()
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
        let accepted = self.handles.signals.watch_accepted();
        let started = match self.prune().await {
            Ok(()) => self.start_idle(session),
            failed => failed,
        };
        let error = started
            .err()
            .map(|error| error.report().to_string())
            .or_else(|| self.lanes.iter().find_map(|lane| lane.error.clone()));
        self.status.set(Loop::Transfers, error);
        tokio::select! {
            () = accepted.wait() => {}
            () = self.finished() => {}
            () = time::sleep(CHECK_INTERVAL) => {}
        }
    }

    async fn reset(&mut self) {
        for lane in &mut self.lanes {
            lane.stop().await;
        }
    }
}

// All of them, from the one after the last that was tried.
fn after<T>(items: &[T], tried: impl Fn(&T) -> bool) -> impl Iterator<Item = &T> {
    let next = items.iter().position(tried).map_or(0, |last| last + 1);
    let (before, rest) = items.split_at(next);
    rest.iter().chain(before)
}

// An instance that waits for an image which no other transfer brings.
fn missing_image(
    images: &WorkerImages,
    journal: &WorkerJournal,
    tried: Option<InstanceId>,
    fetched: impl Fn(&ContentDigest) -> bool,
) -> Result<Option<Instance>> {
    let restores: HashMap<_, _> = journal
        .list_restore_sources()?
        .into_iter()
        .map(|(instance, source)| (instance.id, source.checkpoint))
        .collect();
    let instances = journal.list_execution_instances()?;
    for instance in after(&instances, |instance| Some(instance.id) == tried) {
        if instance.desired == DesiredState::Running
            && matches!(instance.observed, ObservedState::Pending { .. })
            && !fetched(&instance.spec.image)
            && images.failure(instance.attempt).is_none()
            && images
                .missing(instance, restores.get(&instance.id).copied())?
                .is_some()
        {
            return Ok(Some(instance.clone()));
        }
    }
    Ok(None)
}

fn missing_bundle(
    root: &StateRoot,
    journal: &WorkerJournal,
) -> Result<Option<(InstanceId, ContentDigest)>> {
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

// The worker that holds checkpoint `id` for this one to read, when its
// routes name one and a way to reach it.
fn holder(root: &StateRoot, id: CheckpointId) -> Result<Option<NodeId>> {
    let here = load_membership(root, Role::Worker)?.node();
    Ok(RouteTable::load(root)?.and_then(|table| {
        table
            .checkpoints
            .iter()
            .find(|route| route.checkpoint == id && route.holder != here)
            .map(|route| route.holder)
            .filter(|holder| table.ingress.contains_key(holder))
    }))
}

// The routes of the checkpoints that this worker copies or has a copy of.
fn copies(root: &StateRoot, table: RouteTable) -> Result<impl Iterator<Item = CheckpointRoute>> {
    let here = load_membership(root, Role::Worker)?.node();
    Ok(table
        .checkpoints
        .into_iter()
        .filter(move |route| route.copy.as_ref().is_some_and(|copy| copy.node == here)))
}

// `None` while nobody can tell which copies are still wanted.
fn kept_copies(root: &StateRoot) -> Result<Option<Vec<CheckpointId>>> {
    let Some(table) = RouteTable::load(root)?.filter(|table| !table.routes.keep_unnamed) else {
        return Ok(None);
    };
    Ok(Some(
        copies(root, table)?.map(|route| route.checkpoint).collect(),
    ))
}

fn unfinished_copies(root: &StateRoot) -> Result<Vec<CheckpointId>> {
    let Some(table) = RouteTable::load(root)? else {
        return Ok(Vec::new());
    };
    Ok(copies(root, table)?
        .filter(|route| route.copy.as_ref().is_some_and(|copy| !copy.whole))
        .map(|route| route.checkpoint)
        .collect())
}

fn missing_checkpoints(
    root: &StateRoot,
    journal: &WorkerJournal,
) -> Result<Vec<(Instance, CheckpointId)>> {
    // A fork waits for the checkpoint that this worker still captures for it.
    let captured: HashSet<CheckpointId> = journal
        .list_checkpoint_work()?
        .into_iter()
        .map(|record| record.id)
        .collect();
    Ok(journal
        .list_restore_sources()?
        .into_iter()
        // An attempt that has launched no longer reads its restore source,
        // which may since have been removed.
        .filter(|(instance, source)| {
            instance.desired == DesiredState::Running
                && matches!(instance.observed, ObservedState::Pending { .. })
                && !captured.contains(&source.checkpoint)
                && !checkpoints::present(root, source.checkpoint)
        })
        .map(|(instance, source)| (instance, source.checkpoint))
        .collect())
}

// The leader of one session, as transfers see it.
struct Leader {
    root: StateRoot,

    link: MemberLink,

    images: WorkerImages,

    session: WorkerSession,

    options: TransferOptions,
}

impl Leader {
    // Gets an image that no instance here waits for yet.
    async fn prepare_image(&self, image: &RuntimeImage) -> Result<()> {
        let provided = self.provide_image(image).await;
        self.images.note(image, provided.as_ref().err());
        provided
    }

    // Fetches an image, and makes the disk that a VM boots of it.
    async fn provide_image(&self, image: &RuntimeImage) -> Result<()> {
        let RuntimeImage { image: id, runtime } = image;
        let cache = self.images.cache();
        let image = if let Some(image) = cache.find(id)? {
            image
        } else {
            let request = ImageRequest {
                session: self.session,
                image: id.clone(),
            };
            // What needed it may have been removed since.
            let Some(image) = self.link.call(&request).await? else {
                return Ok(());
            };
            if image.id() != id {
                return Err(Error::denied("the leader answered with another image"));
            }
            image
        };
        let missing = task::block_in_place(|| -> Result<_> {
            cache.add(&image)?;
            self.images.make_room(&image, *runtime)?;
            Ok(cache.pieces().missing(&image))
        })?;
        for blob in missing {
            if cache.link_blob(&blob.digest)? {
                continue;
            }

            artifacts::fetch_blob(&cache.pieces(), &blob, |offset| {
                let request = Artifact::Image(ImageChunk {
                    session: self.session,
                    image: id.clone(),
                    blob: blob.digest.clone(),
                    offset,
                });
                async move { self.artifact(&request).await }
            })
            .await?;
        }

        if *runtime == Runtime::Firecracker {
            self.images.make_disk(&image).await?;
        }
        Ok(())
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
        if self.options.beside_controller {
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
            // as that of a stale session, a full project, or a full disk, but not forever.
            Err(error)
                if error.is_not_found()
                    || (matches!(
                        error.category(),
                        Category::QuotaExceeded | Category::StorageFull
                    ) && dataset::expired(&self.root, output)?) =>
            {
                dataset::discard(&self.root, output)?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    // A restore reads its checkpoint from the worker that holds it, when its
    // routes reach one, and otherwise, or when the holder fails, from an
    // export on the controllers, which the first ask requests and which is
    // asked for again until they hold it.
    async fn fetch_checkpoint(&self, id: CheckpointId, lazily: bool) -> Result<()> {
        if let Some(holder) = holder(&self.root, id)? {
            match self.fetch_held_checkpoint(holder, id, lazily).await {
                Ok(()) => return Ok(()),
                Err(error) => diagnostic::warning!(
                    "reading checkpoint {id} from worker {holder}: {}",
                    error.report()
                ),
            }
        }

        let fetched = self.fetch_exported_checkpoint(id).await;
        self.unless_busy(fetched).await
    }

    // Copies a checkpoint for a sandbox that may wake here, and tells the leader
    // once all of it has arrived.
    async fn copy_checkpoint(&self, id: CheckpointId) -> Result<()> {
        if !checkpoints::present(&self.root, id) {
            self.fetch_checkpoint(id, false).await?;
        }

        // The controllers may still wait for it from its holder.
        if checkpoints::present(&self.root, id) {
            self.upload(Subject::Copy { id }, Step::Finish).await?;
        }
        Ok(())
    }

    async fn fetch_held_checkpoint(
        &self,
        holder: NodeId,
        id: CheckpointId,
        lazily: bool,
    ) -> Result<()> {
        let reads = Arc::new(AsyncMutex::new(HolderReads::new(
            self.root.clone(),
            holder,
            id,
        )));
        let read = |part, offset| {
            let reads = Arc::clone(&reads);
            async move { reads.lock().await.read(part, offset).await }
        };
        if lazily {
            lazy::fetch(&self.root, id, read).await
        } else {
            checkpoints::fetch(&self.root, id, None, Retention::Sweep, read).await
        }
    }

    async fn fetch_exported_checkpoint(&self, id: CheckpointId) -> Result<()> {
        checkpoints::fetch(&self.root, id, None, Retention::Sweep, |part, offset| {
            let request = Artifact::Checkpoint(CheckpointChunk {
                session: self.session,
                checkpoint: id,
                part,
                offset,
            });
            async move { self.artifact(&request).await }
        })
        .await
    }

    async fn export(&self, id: CheckpointId) -> Result<()> {
        let subject = Subject::Checkpoint { id };
        checkpoints::upload(&self.root, id, |step| self.upload(subject, step)).await
    }

    async fn export_volume(&self, volume: &Volume) -> Result<()> {
        let subject = Subject::Volume { id: volume.id };
        volumes::upload(&self.root, volume, |step| self.upload(subject, step)).await
    }

    // Sends the content that a volume has at one moment to the controllers. A
    // volume that a starting or stopping instance holds is retried; one that
    // cannot be read fails the backup.
    async fn back_up_volume(&self, volume: &Volume) -> Result<()> {
        let id = volume
            .backup
            .ok_or_else(|| Error::internal("the volume has no pending backup"))?;
        let backup = BackupTransfer { leader: self, id };
        let manifest = volume_backup::send(&self.root, volume, id, CHUNK_BYTES, &backup).await?;
        backup.step(BackupStep::Finish { manifest }).await?;
        Ok(())
    }

    // Copies the data of the volume or the backup that a new allocation is filled
    // from. The controller answers Busy until the old worker exported it; data
    // that cannot match fails the allocation.
    async fn import_volume(&self, volume: &Volume) -> Result<()> {
        let imported = match &volume.source {
            Some(Source::Backup { manifest, .. }) => {
                volume_backup::import(&self.root, volume, manifest, |file, offset| {
                    let request = Artifact::Backup(BackupChunk {
                        session: self.session,
                        volume: volume.id,
                        file,
                        offset,
                    });
                    async move { self.artifact(&request).await }
                })
                .await
            }
            _ => {
                volumes::import(&self.root, volume, |part, offset| {
                    let request = Artifact::Volume(VolumeChunk {
                        session: self.session,
                        volume: volume.id,
                        part,
                        offset,
                    });
                    async move { self.artifact(&request).await }
                })
                .await
            }
        };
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
            Err(error) if error.is_busy() => {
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

// The leader as the receiver of one backup.
struct BackupTransfer<'a> {
    leader: &'a Leader,

    id: BackupId,
}

impl BackupTransfer<'_> {
    async fn step(&self, step: BackupStep) -> Result<Vec<Missing>> {
        let request = BackupUpload {
            session: self.leader.session,
            backup: self.id,
            step,
        };
        self.leader.link.call(&request).await
    }
}

impl Receiver for BackupTransfer<'_> {
    async fn lacking(&self, files: Vec<Missing>) -> Result<Vec<Missing>> {
        self.step(BackupStep::Ask { files }).await
    }

    async fn send(&self, file: Missing, data: Vec<u8>) -> Result<Option<Missing>> {
        let rest = self.step(BackupStep::Piece { file, data }).await?;
        Ok(rest.into_iter().next())
    }

    async fn fail(&self, reason: String) -> Result<()> {
        self.step(BackupStep::Fail { reason }).await?;
        Ok(())
    }
}

fn wanted(journal: &WorkerJournal, instance: InstanceId) -> Result<bool> {
    Ok(journal.find_execution_instance(instance)?.desired == DesiredState::Running)
}

// An instance that the journal no longer has isn't wanted; one that it can't
// tell about may be.
fn still_wanted(root: &StateRoot, instance: InstanceId) -> Result<bool> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    match wanted(&journal, instance) {
        Err(error) if error.is_not_found() => Ok(false),
        found => found,
    }
}
