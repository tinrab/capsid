use std::{
    collections::HashMap,
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread,
};

use capsid_artifact::{ArtifactCache, Writer};
use capsid_core::{len_u64, thread::JoinExt as _};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_image_catalog::PullJournal;
use capsid_model::{
    PendingReason, PreparationId, ProjectId, RequestId,
    image::{
        Availability, ImportRequest, ObjectSpec, State as PreparationState,
        pull::{Pinned, PullOperation, PullRequest, State},
    },
    time::UnixMillis,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::image::{FailureCategory, ImageFailure};
use capsid_registry::{Credentials, RegistryClient, RegistryOptions};
use capsid_store::ControllerStore;
use tokio::{runtime::Builder, sync::oneshot};

use crate::{
    Controller,
    pull::{
        ACQUISITION_RESERVATION, MAX_ACQUISITIONS, MAX_PENDING_EVENTS, MAX_QUEUED,
        acquire::acquire, find, registry_login,
    },
    turns::{admit, in_turns},
};

// The host's admission as an acquisition sees it: it records what running
// acquisitions reserve and decides whether another may start.
pub trait AcquisitionAdmission {
    fn reserve_acquisitions(&mut self, reservations: Reservations);

    fn acquisition_wait(&self) -> Result<Option<PendingReason>>;
}

// What launching an acquisition needs from the controller context besides the image catalog.
pub struct Launch<'a> {
    pub store: &'a mut ControllerStore,

    pub admission: &'a mut dyn AcquisitionAdmission,

    pub keyring: &'a Keyring,
}

impl Launch<'_> {
    fn reborrow(&mut self) -> Launch<'_> {
        Launch {
            store: &mut *self.store,
            admission: &mut *self.admission,
            keyring: self.keyring,
        }
    }
}

pub(crate) enum Event {
    Resolved(Pinned, SyncSender<()>),
    Acquired(ObjectSpec, Vec<Writer>),
    Failed(ImageFailure),
}

struct Work {
    worker: thread::JoinHandle<Result<()>>,

    cancel: oneshot::Sender<()>,

    events: Receiver<Event>,

    pending: Option<Event>,
}

pub struct Puller {
    root: StateRoot,

    journal: PullJournal,

    client: RegistryClient,

    work: HashMap<RequestId, Work>,
}

impl Puller {
    pub fn open(root: &StateRoot, options: RegistryOptions) -> Result<Self> {
        Ok(Self {
            root: root.clone(),
            journal: PullJournal::open(root)?,
            client: RegistryClient::create(options)?,
            work: HashMap::new(),
        })
    }

    pub fn client(&self) -> RegistryClient {
        self.client.clone()
    }

    pub fn reservations(&self) -> Reservations {
        Reservations {
            memory_mib: ACQUISITION_RESERVATION.memory_mib * len_u64(self.work.len()),
            disk_bytes: ACQUISITION_RESERVATION.disk_bytes * len_u64(self.work.len()),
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
            .join_named("registry acquisition worker")
            .map_err(|error| ImageFailure::new(FailureCategory::Interrupted, error))?
            .map_err(|error| error.image_failure(FailureCategory::Unclassified))
    }

    pub fn find(&self, id: RequestId) -> Result<PullOperation> {
        find(&self.journal, id)
    }

    fn save(&self, operation: &PullOperation) -> Result<()> {
        Ok(self
            .journal
            .update_pull(operation.request.request_id, operation)?)
    }

    pub fn start(
        &mut self,
        project: ProjectId,
        request: PullRequest,
        images: &Controller,
    ) -> Result<PullOperation> {
        if let Some(old) = self.journal.get_pull::<PullOperation>(request.request_id)? {
            if old.project != project || old.request != request {
                return Err(Error::conflict(
                    "pull request ID was already used with a different reference",
                ));
            }
            return Ok(old);
        }

        images.assets("image acquisition")?;
        admit(
            "registry pull queue",
            MAX_QUEUED,
            project,
            &self.queued()?,
            |job| job.project,
        )?;

        let _guard = ArtifactCache::open(&self.root).try_lock()?;
        let operation = PullOperation {
            request,
            project,
            state: State::Queued { reason: None },
            selection: None,
            archive: None,
            preparation: None,
        };
        self.journal.insert_pull(
            operation.request.request_id,
            project,
            &operation.request.reference.to_string(),
            &operation,
        )?;
        Ok(operation)
    }

    pub(crate) fn sweep(&mut self, awaited: &[RequestId], now: UnixMillis) -> Result<()> {
        Ok(self.journal.sweep(awaited, now)?)
    }

    fn queued(&self) -> Result<Vec<PullOperation>> {
        let mut jobs = self.journal.list_pending_pulls::<PullOperation>()?;
        jobs.retain(PullOperation::pending);
        Ok(jobs)
    }

    // Answers the first error after every pull had its turn, so that one which
    // can't go on doesn't hold up the others.
    pub fn poll(&mut self, images: &mut Controller, mut launch: Launch<'_>) -> Result<()> {
        let mut result = Ok(());
        for job in in_turns(self.queued()?, |job| job.project) {
            let advanced = self.advance(images, launch.reborrow(), job);
            result = result.and(advanced);
        }
        result
    }

    fn advance(
        &mut self,
        images: &mut Controller,
        launch: Launch<'_>,
        job: PullOperation,
    ) -> Result<()> {
        if let Some(preparation) = job.preparation {
            return self.observe_preparation(images, job, preparation);
        }

        if self.work.contains_key(&job.request.request_id) {
            return self.receive(images, job);
        }

        if let Some(archive) = job.archive.clone() {
            // A lost handoff retries the same immutable import request.
            let Some(_guard) = ArtifactCache::open(&self.root).lock_if_free()? else {
                return Ok(());
            };
            return self.import(images, job, &archive);
        }

        if self.work.len() < MAX_ACQUISITIONS {
            return self.launch(launch, job);
        }
        Ok(())
    }

    // Fails the pull for an error that stays; a store or a keyring that can't
    // answer now is asked again on the next pass.
    fn settle(&self, job: PullOperation, error: Error) -> Result<()> {
        if error.is_infrastructure() || error.is_busy() {
            return Err(error);
        }
        self.fail(job, error.image_failure(FailureCategory::Unclassified))
    }

    fn fail(&self, mut job: PullOperation, failure: ImageFailure) -> Result<()> {
        job.state = State::Failed {
            reason: failure.reason,
            category: failure.category,
        };
        self.save(&job)
    }

    fn observe_preparation(
        &self,
        images: &Controller,
        mut job: PullOperation,
        preparation: PreparationId,
    ) -> Result<()> {
        let prepared = images.find(preparation)?;
        match prepared.state {
            PreparationState::Ready { image, .. } => {
                let Some(_guard) = ArtifactCache::open(&self.root).lock_if_free()? else {
                    return Ok(());
                };
                if job
                    .selection
                    .as_ref()
                    .is_none_or(|selection| selection.manifest != image.manifest)
                {
                    let failure = ImageFailure::new(
                        FailureCategory::ConversionFailed,
                        "builder returned a different source manifest",
                    );
                    return self.fail(job, failure);
                }

                if prepared.availability == Availability::Evicted {
                    let failure = ImageFailure::new(
                        FailureCategory::ContentUnavailable,
                        "preparation was evicted before registry publication",
                    );
                    return self.fail(job, failure);
                }

                self.publish(images, &job, preparation)?;
                job.state = State::Ready;
                Ok(self.save(&job)?)
            }
            PreparationState::Failed { reason, category } => {
                self.fail(job, ImageFailure { category, reason })
            }
            PreparationState::Unknown { reason } => self.fail(
                job,
                ImageFailure {
                    category: FailureCategory::UnknownOutcome,
                    reason,
                },
            ),
            _ => Ok(()),
        }
    }

    fn publish(
        &self,
        images: &Controller,
        job: &PullOperation,
        preparation: PreparationId,
    ) -> Result<()> {
        let reference = &job.request.reference;
        let project = job.project;
        let owner = self
            .journal
            .get_name_owner(project, &reference.to_string())?;
        if owner == Some(job.request.request_id) {
            images.publish_registry_name(
                project,
                &reference.to_string(),
                job.request.runtime,
                preparation,
            )?;
        }

        if let Some(selection) = &job.selection {
            for digest in [&selection.root, &selection.manifest] {
                let name = format!(
                    "{}/{}@{digest}",
                    reference.registry(),
                    reference.repository()
                );
                images.publish_registry_name(project, &name, job.request.runtime, preparation)?;
            }
        }
        Ok(())
    }

    fn next_event(&mut self, id: RequestId) -> Option<Event> {
        let work = self.work.get_mut(&id)?;
        if let Some(event) = work.pending.take() {
            return Some(event);
        }

        match work.events.try_recv() {
            Ok(event) => Some(event),
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Disconnected) => Some(Event::Failed(ImageFailure::new(
                FailureCategory::Interrupted,
                "registry acquisition worker stopped",
            ))),
        }
    }

    fn defer(&mut self, id: RequestId, event: Event) {
        if let Some(work) = self.work.get_mut(&id) {
            work.pending = Some(event);
        }
    }

    fn receive(&mut self, images: &mut Controller, mut job: PullOperation) -> Result<()> {
        let id = job.request.request_id;
        let Some(event) = self.next_event(id) else {
            return Ok(());
        };
        // A worker that sent its final event may still be running; keep the
        // event until it has exited.
        let finished = self
            .work
            .get(&id)
            .is_some_and(|work| work.worker.is_finished());
        match event {
            Event::Resolved(selection, accepted) => {
                job.selection = Some(selection);
                job.state = State::Transferring;
                self.save(&job)?;
                let _ = accepted.send(());
                Ok(())
            }
            event if !finished => {
                self.defer(id, event);
                Ok(())
            }
            Event::Acquired(archive, pins) => {
                let Some(_guard) = ArtifactCache::open(&self.root).lock_if_free()? else {
                    self.defer(id, Event::Acquired(archive, pins));
                    return Ok(());
                };
                // From this point a failed metadata write must be retried
                // from durable state, rather than mistaken for worker loss.
                if let Err(failure) = self.finish(id) {
                    return self.fail(job, failure);
                }

                // The archive pointer precedes the independently durable import.
                job.archive = Some(archive.clone());
                self.save(&job)?;
                let imported = self.import(images, job, &archive);
                drop(pins);
                imported
            }
            Event::Failed(failure) => {
                let failure = self.finish(id).err().unwrap_or(failure);
                self.fail(job, failure)
            }
        }
    }

    // The caller holds the cache's lock.
    fn import(
        &self,
        images: &mut Controller,
        mut job: PullOperation,
        archive: &ObjectSpec,
    ) -> Result<()> {
        let prepared = match images.import_registry(import_request(&job, archive), job.project) {
            Ok(prepared) => prepared,
            Err(error) => return self.settle(job, error),
        };
        job.preparation = Some(prepared.id);
        job.state = State::Preparing;
        self.save(&job)
    }

    fn launch(&mut self, launch: Launch<'_>, mut job: PullOperation) -> Result<()> {
        let Launch {
            store,
            admission,
            keyring,
        } = launch;
        admission.reserve_acquisitions(self.reservations());
        if let Some(reason) = admission.acquisition_wait()? {
            if !matches!(&job.state, State::Queued { reason: Some(current) } if *current == reason)
            {
                job.state = State::Queued {
                    reason: Some(reason),
                };
                self.save(&job)?;
            }
            return Ok(());
        }

        job.state = if job.selection.is_some() {
            State::Transferring
        } else {
            State::Resolving
        };
        self.save(&job)?;
        let credentials = match registry_login(store, keyring, job.project, &job.request.reference)
        {
            Ok(credentials) => credentials,
            Err(error) => return self.settle(job, error),
        };
        let id = job.request.request_id;
        let (sender, events) = mpsc::sync_channel(MAX_PENDING_EVENTS);
        let (cancel, cancelled) = oneshot::channel();
        let client = self.client.clone();
        let root = self.root.clone();
        let worker = thread::Builder::new()
            .name("capsid-registry".into())
            .spawn(move || {
                let result =
                    acquire_until_cancelled(&root, &client, &job, credentials, &sender, cancelled)
                        .and_then(|()| fault::point(&root, "pull_worker_finishing", id));
                if let Err(error) = &result {
                    let failure = error.image_failure(FailureCategory::Unclassified);
                    let _ = sender.send(Event::Failed(failure));
                }
                result
            })?;
        self.work.insert(
            id,
            Work {
                worker,
                cancel,
                events,
                pending: None,
            },
        );
        Ok(())
    }
}

impl Drop for Puller {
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

fn import_request(job: &PullOperation, archive: &ObjectSpec) -> ImportRequest {
    ImportRequest {
        request_id: job.request.request_id,
        archive: archive.digest.clone(),
        name: job.request.reference.to_string(),
        reference: None,
        manifest: job
            .selection
            .as_ref()
            .map(|selection| selection.manifest.clone()),
        runtime: job.request.runtime,
    }
}

fn acquire_until_cancelled(
    root: &StateRoot,
    client: &RegistryClient,
    job: &PullOperation,
    credentials: Option<Credentials>,
    events: &SyncSender<Event>,
    cancelled: oneshot::Receiver<()>,
) -> Result<()> {
    // no-slop-allow: no-runtime-builder -- a pull runs on its own thread and blocks on synchronous channels inside its async acquisition
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        tokio::select! {
            result = acquire(root, client, job, credentials.as_ref(), events) => result,
            _ = cancelled => Err(Error::internal(
                "registry acquisition cancelled during controller shutdown",
            )),
        }
    })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use capsid_core::testing::Result;
    use capsid_protocol::ContentDigest;

    use super::*;

    #[test]
    fn test_shutdown_drops_selection_acknowledgements_before_joining_workers() -> Result {
        let root = tempfile::tempdir()?;
        let mut jobs = Puller::open(&StateRoot::new(root.path()), RegistryOptions::default())?;
        let digest = ContentDigest::read(b"plan".as_slice())?;
        let selection = Pinned {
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
        let (cancel, _cancelled) = oneshot::channel();
        let disconnected = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&disconnected);
        let worker = thread::spawn(move || -> capsid_error::Result<()> {
            let (accepted, acknowledgement) = mpsc::sync_channel(1);
            sender
                .send(Event::Resolved(selection, accepted))
                .map_err(|_| Error::internal("pull events closed"))?;
            started
                .send(())
                .map_err(|_| Error::internal("test start signal closed"))?;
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
            .map_err(|_| Error::timed_out("worker did not start"))?;
        assert_eq!(jobs.reservations(), ACQUISITION_RESERVATION);
        drop(jobs);
        assert!(
            disconnected.load(Ordering::SeqCst),
            "shutdown waited for an acknowledgement it still owned"
        );
        Ok(())
    }
}
