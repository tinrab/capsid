//! Durable anonymous registry pulls. Network work never runs on the controller.

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread,
};

use cell_image::{
    ContentDigest,
    builder::MAX_SOURCE_BYTES,
    failure::{FailureCategory, ImageFailure},
};
use cell_registry::{
    Credentials, RegistryClient, RegistryOptions, RegistryReference, ResolvedImage,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::{
    admission::Reservations,
    client::transport,
    domain::{Instance, PendingReason, PreparationId, RequestId, Runtime, TransferId},
    fault,
    preparation::{Availability, ImageJobs, ImportRequest, PreparationState},
    pruning::Roots,
    secrets::HostKey,
    storage::{ArtifactCache, ObjectSpec, Writer, WriterKind},
    store::{self, ControllerStore},
    worker::Worker,
};

const PLAN_LIMIT: u64 = 40 * 1024 * 1024;
const SOURCE_LIMIT: u64 = MAX_SOURCE_BYTES;
const MAX_ACQUISITIONS: usize = 2;
pub(crate) const ACQUISITION_RESERVATION: Reservations = Reservations {
    memory_mib: 256,
    disk_bytes: 4 * SOURCE_LIMIT,
};

/// Input bound to a durable pull identity before resolving a mutable tag.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    /// Client-generated retry identity.
    pub request_id: RequestId,
    /// Validated registry reference, normalized on decoding.
    pub reference: RegistryReference,
    /// The runtime the pulled image is prepared for.
    #[serde(default)]
    pub runtime: Runtime,
}

/// Progress is separate from application creation, boot, and exit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PullState {
    /// Waiting for shared node capacity or one of two acquisition slots.
    Queued {
        /// The capacity it waits for, when that is what holds it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },
    /// Reading bounded manifests and configuration.
    Resolving,
    /// The immutable selection is committed; acquiring its exact blobs.
    Transferring,
    /// A durable image preparation owns the source archive.
    Preparing,
    /// The preparation completed. Historical success survives cache eviction.
    Ready,
    /// This logical request failed. A fresh request may try again.
    Failed {
        /// A bounded diagnostic without registry response bodies or tokens.
        reason: String,
        /// Machine-readable cause.
        category: FailureCategory,
    },
}

/// Cell's login for a reference's registry, resolved only for one acquisition.
pub(crate) fn registry_login(
    store: &ControllerStore,
    key: Option<&HostKey>,
    reference: &RegistryReference,
) -> io::Result<Option<Credentials>> {
    let Some(key) = key else {
        return Ok(None);
    };
    Ok(store
        .resolve_registry_login(key, reference.registry())
        .map_err(io::Error::other)?
        .map(|(username, password)| Credentials {
            username,
            password: Zeroizing::new(password.expose().to_vec()),
        }))
}

/// Small durable pointers to verified CAS content; no credentials or bulk JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    /// Content identity and size of the validated serialized acquisition plan.
    pub plan: ObjectSpec,
    /// Digest returned by the tag, possibly identifying a multi-platform index.
    pub root: ContentDigest,
    /// Selected Linux amd64 application manifest.
    pub manifest: ContentDigest,
    /// Verified metadata and selected layer identities, protected while pending.
    pub objects: Vec<ObjectSpec>,
}

/// Inspectable request history independent of the current mutable image name.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullOperation {
    /// Original normalized input.
    pub request: PullRequest,
    /// Current acquisition or preparation stage.
    pub state: PullState,
    /// Immutable resolution committed before layer transfer begins.
    pub selection: Option<Selection>,
    /// Opaque OCI transport generated from the selected verified content.
    pub archive: Option<ObjectSpec>,
    /// Existing preparation pipeline's operation identity.
    pub preparation: Option<PreparationId>,
}

impl PullOperation {
    fn pending(&self) -> bool {
        !matches!(self.state, PullState::Ready | PullState::Failed { .. })
    }
}

enum Event {
    Resolved(Selection, SyncSender<()>),
    Acquired(ObjectSpec, Vec<Writer>),
    Failed(ImageFailure),
}

struct Work {
    worker: thread::JoinHandle<io::Result<()>>,
    cancel: tokio::sync::oneshot::Sender<()>,
    events: Receiver<Event>,
    pending: Option<Event>,
}

/// Single-writer registry intent and bounded background acquisition workers.
pub(crate) struct PullJobs {
    root: PathBuf,
    connection: Connection,
    client: RegistryClient,
    work: HashMap<RequestId, Work>,
}

impl PullJobs {
    pub fn open(root: &Path, options: RegistryOptions) -> io::Result<Self> {
        let connection =
            store::open_version(&root.join("pulls.db"), 2).map_err(io::Error::other)?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS pulls(request TEXT PRIMARY KEY, record TEXT
            NOT NULL); CREATE TABLE IF NOT EXISTS registry_names(name TEXT PRIMARY
            KEY, request TEXT NOT NULL REFERENCES pulls(request)); PRAGMA
            user_version=2;",
            )
            .map_err(io::Error::other)?;
        Ok(Self {
            root: root.to_owned(),
            connection,
            client: RegistryClient::create(options).map_err(io::Error::other)?,
            work: HashMap::new(),
        })
    }

    /// Keep the complete budget until the actual acquisition thread has joined.
    pub fn reservations(&self) -> Reservations {
        Reservations {
            memory_mib: ACQUISITION_RESERVATION.memory_mib * self.work.len() as u64,
            disk_bytes: ACQUISITION_RESERVATION.disk_bytes * self.work.len() as u64,
        }
    }

    fn finish(&mut self, id: RequestId) -> Result<(), ImageFailure> {
        let work = self.work.remove(&id).ok_or_else(|| {
            ImageFailure::new(
                FailureCategory::Interrupted,
                "registry acquisition worker ownership disappeared",
            )
        })?;
        work.worker
            .join()
            .map_err(|_| {
                ImageFailure::new(
                    FailureCategory::Interrupted,
                    "registry acquisition worker panicked",
                )
            })?
            .map_err(|error| acquisition_failure(&error))
    }

    pub fn get(&self, id: RequestId) -> io::Result<PullOperation> {
        get(&self.connection, id)
    }

    fn save(&self, operation: &PullOperation) -> io::Result<()> {
        self.connection
            .execute(
                "UPDATE pulls SET record=?1 WHERE request=?2",
                params![
                    serde_json::to_string(operation).map_err(io::Error::other)?,
                    operation.request.request_id.to_string()
                ],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn start(&mut self, request: PullRequest, images: &ImageJobs) -> io::Result<PullOperation> {
        match self.get(request.request_id) {
            Ok(old) if old.request == request => return Ok(old),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "pull request ID was already used with a different reference",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        images.require_assets()?;
        if pending_jobs(&self.connection)?
            .iter()
            .filter(|job| job.pending())
            .count()
            >= 128
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "registry pull queue is full",
            ));
        }
        let _guard = ArtifactCache::open(&self.root).try_lock()?;
        let operation = PullOperation {
            request,
            state: PullState::Queued { reason: None },
            selection: None,
            archive: None,
            preparation: None,
        };
        let tx = self.connection.transaction().map_err(io::Error::other)?;
        tx.execute(
            "INSERT INTO pulls(request,record) VALUES(?1,?2)",
            params![
                operation.request.request_id.to_string(),
                serde_json::to_string(&operation).map_err(io::Error::other)?
            ],
        )
        .map_err(io::Error::other)?;
        // Acceptance order fences mutable-name publication, including across crashes.
        tx.execute(
            "INSERT INTO registry_names(name,request) VALUES(?1,?2) ON CONFLICT(name)
            DO UPDATE SET request=excluded.request",
            params![
                operation.request.reference.to_string(),
                operation.request.request_id.to_string()
            ],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(operation)
    }

    pub fn poll(
        &mut self,
        images: &mut ImageJobs,
        worker: &mut Worker,
        instances: Option<&[Instance]>,
        login: &dyn Fn(&RegistryReference) -> io::Result<Option<Credentials>>,
    ) -> io::Result<()> {
        for mut job in pending_jobs(&self.connection)? {
            if !job.pending() {
                continue;
            }
            let id = job.request.request_id;
            if let Some(preparation) = job.preparation {
                let prepared = images.get(preparation)?;
                match prepared.state {
                    PreparationState::Ready { image, .. } => {
                        let _guard = match ArtifactCache::open(&self.root).try_lock() {
                            Ok(guard) => guard,
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                            Err(error) => return Err(error),
                        };
                        if job
                            .selection
                            .as_ref()
                            .is_none_or(|selection| selection.manifest != image.manifest)
                        {
                            job.state = PullState::Failed {
                                category: FailureCategory::ConversionFailed,
                                reason: "builder returned a different source manifest".to_owned(),
                            };
                        } else if prepared.availability == Availability::Evicted {
                            job.state = PullState::Failed {
                                category: FailureCategory::ContentUnavailable,
                                reason: "preparation was evicted before registry publication"
                                    .to_owned(),
                            };
                        } else {
                            let owner: String = self
                                .connection
                                .query_row(
                                    "SELECT request FROM registry_names WHERE name=?1",
                                    [job.request.reference.to_string()],
                                    |row| row.get(0),
                                )
                                .map_err(io::Error::other)?;
                            if owner == id.to_string() {
                                images.publish_registry_name(
                                    &job.request.reference.to_string(),
                                    job.request.runtime,
                                    preparation,
                                )?;
                            }
                            if let Some(selection) = &job.selection {
                                for digest in [&selection.root, &selection.manifest] {
                                    let name = format!(
                                        "{}/{}@{digest}",
                                        job.request.reference.registry(),
                                        job.request.reference.repository()
                                    );
                                    images.publish_registry_name(
                                        &name,
                                        job.request.runtime,
                                        preparation,
                                    )?;
                                }
                            }
                            job.state = PullState::Ready;
                        }
                        self.save(&job)?;
                    }
                    PreparationState::Failed { reason, category } => {
                        job.state = PullState::Failed { reason, category };
                        self.save(&job)?;
                    }
                    PreparationState::Unknown { reason } => {
                        job.state = PullState::Failed {
                            reason,
                            category: FailureCategory::UnknownOutcome,
                        };
                        self.save(&job)?;
                    }
                    _ => {}
                }
                continue;
            }
            if let Some(work) = self.work.get_mut(&id) {
                let event = match work.pending.take() {
                    Some(event) => event,
                    None => match work.events.try_recv() {
                        Ok(event) => event,
                        Err(TryRecvError::Empty) => continue,
                        Err(TryRecvError::Disconnected) => Event::Failed(ImageFailure::new(
                            FailureCategory::Interrupted,
                            "registry acquisition worker stopped",
                        )),
                    },
                };
                match event {
                    Event::Resolved(selection, accepted) => {
                        job.selection = Some(selection);
                        job.state = PullState::Transferring;
                        self.save(&job)?;
                        let _ = accepted.send(());
                    }
                    Event::Acquired(archive, pins) => {
                        if !work.worker.is_finished() {
                            work.pending = Some(Event::Acquired(archive, pins));
                            continue;
                        }
                        let _guard = match ArtifactCache::open(&self.root).try_lock() {
                            Ok(guard) => guard,
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                                work.pending = Some(Event::Acquired(archive, pins));
                                continue;
                            }
                            Err(error) => return Err(error),
                        };
                        // From this point a failed metadata write must be retried
                        // from durable state, rather than mistaken for worker loss.
                        if let Err(failure) = self.finish(id) {
                            job.state = PullState::Failed {
                                reason: failure.reason,
                                category: failure.category,
                            };
                            self.save(&job)?;
                            continue;
                        }
                        // The archive pointer precedes the independently durable import.
                        job.archive = Some(archive.clone());
                        self.save(&job)?;
                        let result = images.import_registry(ImportRequest {
                            request_id: id,
                            archive: archive.digest,
                            name: job.request.reference.to_string(),
                            reference: None,
                            runtime: job.request.runtime,
                        });
                        match result {
                            Ok(prepared) => {
                                job.preparation = Some(prepared.id);
                                job.state = PullState::Preparing;
                            }
                            Err(error) => {
                                let failure =
                                    ImageFailure::from_io(&error, FailureCategory::Unclassified);
                                job.state = PullState::Failed {
                                    reason: failure.reason,
                                    category: failure.category,
                                };
                            }
                        }
                        self.save(&job)?;
                        drop(pins);
                    }
                    Event::Failed(failure) => {
                        if !work.worker.is_finished() {
                            work.pending = Some(Event::Failed(failure));
                            continue;
                        }
                        let failure = self.finish(id).err().unwrap_or(failure);
                        job.state = PullState::Failed {
                            reason: failure.reason,
                            category: failure.category,
                        };
                        self.save(&job)?;
                    }
                }
            } else if let Some(archive) = job.archive.clone() {
                // A lost handoff retries the same immutable import request.
                let _guard = match ArtifactCache::open(&self.root).try_lock() {
                    Ok(guard) => guard,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(error) => return Err(error),
                };
                let prepared = images.import_registry(ImportRequest {
                    request_id: id,
                    archive: archive.digest,
                    name: job.request.reference.to_string(),
                    reference: None,
                    runtime: job.request.runtime,
                })?;
                job.preparation = Some(prepared.id);
                job.state = PullState::Preparing;
                self.save(&job)?;
            } else if self.work.len() < MAX_ACQUISITIONS {
                worker.reserve_acquisitions(self.reservations());
                let waiting = match instances {
                    Some(all) => worker.acquisition_wait(all)?,
                    None => Some(PendingReason::ReservationsUnavailable),
                };
                if let Some(reason) = waiting {
                    if !matches!(job.state, PullState::Queued { reason: Some(current) } if current == reason)
                    {
                        job.state = PullState::Queued {
                            reason: Some(reason),
                        };
                        self.save(&job)?;
                    }
                    continue;
                }
                job.state = if job.selection.is_some() {
                    PullState::Transferring
                } else {
                    PullState::Resolving
                };
                self.save(&job)?;
                let credentials = login(&job.request.reference)?;
                let (sender, events) = mpsc::sync_channel(2);
                let client = self.client.clone();
                let root = self.root.clone();
                let (cancel, cancelled) = tokio::sync::oneshot::channel();
                let join =
                    thread::Builder::new()
                        .name("cell-registry".into())
                        .spawn(move || {
                            let result = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .and_then(|runtime| {
                                    runtime.block_on(async {
                            tokio::select! {
                                result = acquire(&root, &client, &job, credentials.as_ref(), &sender) => result,
                                _ = cancelled => Err(io::Error::new(io::ErrorKind::Interrupted,
                                    "registry acquisition cancelled during controller shutdown")),
                            }
                        })
                                })
                                .and_then(|()| {
                                    fault::checkpoint(&root, "pull_worker_finishing", id)
                                });
                            if let Err(error) = &result {
                                let _ = sender.send(Event::Failed(acquisition_failure(error)));
                            }
                            result
                        })?;
                self.work.insert(
                    id,
                    Work {
                        worker: join,
                        cancel,
                        events,
                        pending: None,
                    },
                );
            }
        }
        Ok(())
    }
}

impl Drop for PullJobs {
    fn drop(&mut self) {
        let mut workers = Vec::new();
        for (_, work) in self.work.drain() {
            let Work {
                worker,
                cancel,
                events,
                pending,
            } = work;
            let _ = cancel.send(());
            // Dropping queued acknowledgements unblocks a worker waiting for
            // durable selection acceptance before we wait for its actual end.
            drop(events);
            drop(pending);
            workers.push(worker);
        }
        for worker in workers {
            let _ = worker.join();
        }
    }
}

fn acquisition_failure(error: &io::Error) -> ImageFailure {
    let Some(registry) = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<cell_registry::Error>())
    else {
        return ImageFailure::from_io(error, FailureCategory::Unclassified);
    };
    let category = match registry {
        cell_registry::Error::Invalid(_) | cell_registry::Error::Integrity => {
            FailureCategory::InvalidInput
        }
        cell_registry::Error::UnsupportedPlatform(_) => FailureCategory::GuestIncompatible,
        cell_registry::Error::Limit(_) => FailureCategory::ResourceLimit,
        cell_registry::Error::Timeout => FailureCategory::DeadlineExceeded,
        cell_registry::Error::Transport | cell_registry::Error::Status(_) => {
            FailureCategory::ContentUnavailable
        }
        cell_registry::Error::Io(inner) => {
            return ImageFailure::from_io(inner, FailureCategory::Unclassified);
        }
    };
    ImageFailure::new(category, registry)
}

pub(crate) fn get(connection: &Connection, id: RequestId) -> io::Result<PullOperation> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM pulls WHERE request=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    serde_json::from_str(
        &record
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "registry pull not found"))?,
    )
    .map_err(io::Error::other)
}

fn pending_jobs(connection: &Connection) -> io::Result<Vec<PullOperation>> {
    let mut query = connection
        .prepare(
            "SELECT record FROM pulls WHERE json_extract(record,'$.state.kind') NOT
            IN ('ready','failed') ORDER BY rowid",
        )
        .map_err(io::Error::other)?;
    query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(io::Error::other)?
        .map(|row| serde_json::from_str(&row.map_err(io::Error::other)?).map_err(io::Error::other))
        .collect()
}

/// Read under the same cache lock used to plan deletion. Pending selections remain
/// roots after daemon loss even when their ephemeral writer lease has expired.
pub(crate) fn cache_roots(root: &Path, images: &ImageJobs, roots: &mut Roots) -> io::Result<()> {
    let path = root.join("pulls.db");
    if !path.exists() {
        return Ok(());
    }
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    for job in pending_jobs(&connection)?
        .into_iter()
        .filter(PullOperation::pending)
    {
        if let Some(selection) = job.selection {
            roots.objects.insert(selection.plan.digest.hex().to_owned());
            roots.objects.extend(
                selection
                    .objects
                    .into_iter()
                    .map(|object| object.digest.hex().to_owned()),
            );
        }
        if let Some(archive) = job.archive {
            roots.objects.insert(archive.digest.hex().to_owned());
        }
        if let Some(preparation) = job.preparation
            && let PreparationState::Ready { image, .. } = images.get(preparation)?.state
        {
            roots.images.insert(image.id);
        }
    }
    Ok(())
}

fn object(digest: &str, bytes: u64) -> io::Result<ObjectSpec> {
    Ok(ObjectSpec {
        digest: digest.parse().map_err(io::Error::other)?,
        bytes,
    })
}

fn source_objects(image: &ResolvedImage) -> io::Result<Vec<ObjectSpec>> {
    let mut objects = image
        .metadata()
        .iter()
        .map(|entry| {
            object(
                entry.descriptor.digest.as_ref(),
                entry.descriptor.size.get(),
            )
        })
        .collect::<io::Result<Vec<_>>>()?;
    for layer in image.layers().map_err(io::Error::other)? {
        objects.push(object(layer.digest.as_ref(), layer.size.get())?);
    }
    objects.sort_by(|a, b| a.digest.hex().cmp(b.digest.hex()));
    objects.dedup_by(|a, b| a.digest == b.digest);
    Ok(objects)
}

fn cas(root: &Path, object: &ObjectSpec) -> PathBuf {
    root.join("artifacts").join(object.digest.hex())
}

fn verified(path: &Path, object: &ObjectSpec) -> io::Result<bool> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if file.metadata()?.len() != object.bytes || ContentDigest::read(file)? != object.digest {
        return Err(io::Error::other(
            "cached registry content checksum mismatch",
        ));
    }
    Ok(true)
}

async fn acquire(
    root: &Path,
    client: &RegistryClient,
    job: &PullOperation,
    credentials: Option<&Credentials>,
    events: &SyncSender<Event>,
) -> io::Result<()> {
    let cache = ArtifactCache::open(root);
    let mut session = client
        .session(job.request.reference.clone(), credentials)
        .map_err(io::Error::other)?;
    let (image, selection, writer) = if let Some(selection) = &job.selection {
        let mut objects = selection.objects.clone();
        objects.push(selection.plan.clone());
        let writer = cache.reserve(TransferId::new(), objects, None, WriterKind::Preparation)?;
        if selection.plan.bytes > PLAN_LIMIT
            || !verified(&cas(root, &selection.plan), &selection.plan)?
        {
            return Err(io::Error::other(
                "pinned registry resolution is missing or invalid; refusing to resolve its tag again",
            ));
        }
        let image: ResolvedImage =
            serde_json::from_reader(File::open(cas(root, &selection.plan))?.take(PLAN_LIMIT + 1))
                .map_err(io::Error::other)?;
        if image.reference() != &job.request.reference
            || image.root().digest.as_ref() != selection.root.to_string()
            || image.manifest().digest.as_ref() != selection.manifest.to_string()
            || serde_json::to_vec(&source_objects(&image)?).map_err(io::Error::other)?
                != serde_json::to_vec(&selection.objects).map_err(io::Error::other)?
        {
            return Err(io::Error::other(
                "pinned registry resolution identity mismatch",
            ));
        }
        (image, selection.clone(), writer)
    } else {
        let image = session.resolve().await.map_err(io::Error::other)?;
        let bytes = serde_json::to_vec(&image).map_err(io::Error::other)?;
        if bytes.len() as u64 > PLAN_LIMIT {
            return Err(io::Error::other("registry resolution exceeds 40 MiB"));
        }
        let plan = ObjectSpec {
            digest: ContentDigest::read(bytes.as_slice())?,
            bytes: bytes.len() as u64,
        };
        let objects = source_objects(&image)?;
        let mut reserved = objects.clone();
        reserved.push(plan.clone());
        let writer = cache.reserve(TransferId::new(), reserved, None, WriterKind::Preparation)?;
        let path = writer.staging()?.join(format!("{}.tmp", plan.digest.hex()));
        let mut file = File::create(&path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        writer.publish(&plan, &path)?;
        let selection = Selection {
            plan,
            root: image
                .root()
                .digest
                .to_string()
                .parse()
                .map_err(io::Error::other)?,
            manifest: image
                .manifest()
                .digest
                .to_string()
                .parse()
                .map_err(io::Error::other)?,
            objects,
        };
        let (accepted, ack) = mpsc::sync_channel(1);
        events
            .send(Event::Resolved(selection.clone(), accepted))
            .map_err(io::Error::other)?;
        ack.recv().map_err(io::Error::other)?;
        (image, selection, writer)
    };
    fault::checkpoint(root, "pull_resolved", job.request.request_id)?;
    for entry in image.metadata() {
        let object = object(
            entry.descriptor.digest.as_ref(),
            entry.descriptor.size.get(),
        )?;
        if !verified(&cas(root, &object), &object)? {
            let path = writer
                .staging()?
                .join(format!("{}.tmp", object.digest.hex()));
            let mut file = File::create(&path)?;
            file.write_all(&entry.bytes)?;
            file.sync_all()?;
            writer.publish(&object, &path)?;
        }
    }
    for layer in image.layers().map_err(io::Error::other)? {
        let object = object(layer.digest.as_ref(), layer.size.get())?;
        if !verified(&cas(root, &object), &object)? {
            let path = writer
                .staging()?
                .join(format!("{}.tmp", object.digest.hex()));
            session
                .download(&layer, &path)
                .await
                .map_err(io::Error::other)?;
            writer.publish(&object, &path)?;
        }
    }
    fault::checkpoint(root, "pull_transferred", job.request.request_id)?;
    // The transport archive is an internal derivative, not a new public format.
    // Only opaque metadata/blobs are packaged; layers are unpacked in the builder.
    let layout = writer.staging()?.join("layout");
    fs::create_dir_all(layout.join("blobs/sha256"))?;
    for object in &selection.objects {
        fs::hard_link(
            cas(root, object),
            layout.join("blobs/sha256").join(object.digest.hex()),
        )?;
    }
    fs::write(
        layout.join("oci-layout"),
        b"{\"imageLayoutVersion\":\"1.0.0\"}",
    )?;
    fs::write(
        layout.join("index.json"),
        serde_json::to_vec(&serde_json::json!({"schemaVersion":2,"manifests":[image.manifest()]}))
            .map_err(io::Error::other)?,
    )?;
    let mut file = tempfile::tempfile_in(writer.staging()?)?;
    transport::pack_layout(&layout, &mut file, SOURCE_LIMIT)?;
    file.sync_all()?;
    file.rewind()?;
    let archive = ObjectSpec {
        bytes: file.metadata()?.len(),
        digest: ContentDigest::read(&mut file)?,
    };
    let publication = cache.reserve(
        TransferId::new(),
        vec![archive.clone()],
        None,
        WriterKind::Preparation,
    )?;
    let path = publication
        .staging()?
        .join(format!("{}.tmp", archive.digest.hex()));
    file.rewind()?;
    let mut output = File::create(&path)?;
    io::copy(&mut file, &mut output)?;
    output.sync_all()?;
    publication.publish(&archive, &path)?;
    fault::checkpoint(root, "pull_archived", job.request.request_id)?;
    events
        .send(Event::Acquired(archive, vec![writer, publication]))
        .map_err(io::Error::other)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;

    #[test]
    fn shutdown_drops_selection_acknowledgements_before_joining_workers() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let mut jobs = PullJobs::open(root.path(), RegistryOptions::default())?;
        let digest = ContentDigest::read(b"plan".as_slice())?;
        let selection = Selection {
            plan: ObjectSpec {
                digest: digest.clone(),
                bytes: 4,
            },
            root: digest.clone(),
            manifest: digest,
            objects: Vec::new(),
        };
        let (sender, events) = mpsc::sync_channel(2);
        let (started, ready) = mpsc::sync_channel(1);
        let (cancel, _cancelled) = tokio::sync::oneshot::channel();
        let disconnected = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&disconnected);
        let worker = thread::spawn(move || -> io::Result<()> {
            let (accepted, acknowledgement) = mpsc::sync_channel(1);
            sender
                .send(Event::Resolved(selection, accepted))
                .map_err(io::Error::other)?;
            started.send(()).map_err(io::Error::other)?;
            observed.store(
                matches!(
                    acknowledgement.recv_timeout(Duration::from_secs(1)),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ),
                Ordering::SeqCst,
            );
            Ok(())
        });
        jobs.work.insert(
            RequestId::new(),
            Work {
                worker,
                cancel,
                events,
                pending: None,
            },
        );
        ready
            .recv_timeout(Duration::from_secs(2))
            .map_err(io::Error::other)?;
        assert_eq!(jobs.reservations(), ACQUISITION_RESERVATION);
        drop(jobs);
        assert!(
            disconnected.load(Ordering::SeqCst),
            "shutdown waited for an acknowledgement it still owned"
        );
        Ok(())
    }
}
