use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread,
};

use capsid_artifact::{ArtifactCache, Writer};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::secret::HostKey;
use capsid_image_catalog::PullJournal;
use capsid_model::{
    Instance, PendingReason, PreparationId, ProjectId, RequestId,
    image::{
        Availability, ImportRequest, ObjectSpec, State as PreparationState,
        pull::{Pinned, PullOperation, PullRequest, State},
    },
    project::queue_share,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::image::{FailureCategory, ImageFailure};
use capsid_registry::{Credentials, RegistryClient, RegistryOptions};
use capsid_store::ControllerStore;
use tokio::sync::oneshot;

use crate::{
    Controller,
    pull::{
        ACQUISITION_RESERVATION, MAX_ACQUISITIONS, MAX_PENDING_EVENTS, MAX_QUEUED,
        acquire::acquire, find, registry_login,
    },
};

fn owner(request: &PullRequest) -> ProjectId {
    request.project.unwrap_or(ProjectId::DEFAULT)
}

// Orders queued pulls so that projects take turns: each project's first pull,
// then each one's second, and so on, in queue order within a turn. One
// project's long queue then does not hold back another project's first pull.
pub(crate) fn in_turns(jobs: Vec<PullOperation>) -> Vec<PullOperation> {
    let mut turns: HashMap<ProjectId, usize> = HashMap::new();
    let mut ranked: Vec<(usize, PullOperation)> = jobs
        .into_iter()
        .map(|job| {
            let turn = turns.entry(owner(&job.request)).or_default();
            *turn += 1;
            (*turn, job)
        })
        .collect();
    ranked.sort_by_key(|(turn, _)| *turn);
    ranked.into_iter().map(|(_, job)| job).collect()
}

// The worker's admission as an acquisition sees it: it records what running
// acquisitions reserve and decides whether another may start.
pub trait AcquisitionAdmission {
    fn reserve_acquisitions(&mut self, reservations: Reservations);

    fn acquisition_wait(&self, instances: &[Instance]) -> Result<Option<PendingReason>>;
}

// What launching an acquisition needs from the controller context besides the image catalog.
pub struct Launch<'a> {
    pub store: &'a mut ControllerStore,

    pub worker: &'a mut dyn AcquisitionAdmission,

    pub instances: Option<&'a [Instance]>,

    pub key: Option<&'a HostKey>,
}

impl Launch<'_> {
    fn reborrow(&mut self) -> Launch<'_> {
        Launch {
            store: &mut *self.store,
            worker: &mut *self.worker,
            instances: self.instances,
            key: self.key,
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
    root: PathBuf,
    journal: PullJournal,
    client: RegistryClient,
    work: HashMap<RequestId, Work>,
}

impl Puller {
    pub fn open(root: &Path, options: RegistryOptions) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            journal: PullJournal::open(root)?,
            client: RegistryClient::create(options)?,
            work: HashMap::new(),
        })
    }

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
            .map_err(|error| error.failure(FailureCategory::Unclassified))
    }

    pub fn find(&self, id: RequestId) -> Result<PullOperation> {
        find(&self.journal, id)
    }

    fn save(&self, operation: &PullOperation) -> Result<()> {
        Ok(self
            .journal
            .update(operation.request.request_id, operation)?)
    }

    pub fn start(&mut self, request: PullRequest, images: &Controller) -> Result<PullOperation> {
        match self.find(request.request_id) {
            Ok(old) if old.request == request => return Ok(old),
            Ok(_) => {
                return Err(Error::conflict(
                    "pull request ID was already used with a different reference",
                ));
            }
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(error),
        }

        images.require_assets()?;
        // A project other than `default` holds at most its share of the queue,
        // as with the queues in the controller store.
        let queued = self.queued()?;
        let project = owner(&request);
        let share = queue_share(MAX_QUEUED as u64);
        if project != ProjectId::DEFAULT
            && queued
                .iter()
                .filter(|job| owner(&job.request) == project)
                .count() as u64
                >= share
        {
            return Err(Error::busy(format!(
                "the project holds {share} entries of the registry pull queue, its share"
            )));
        }

        if queued.len() >= MAX_QUEUED {
            return Err(Error::busy("the registry pull queue is full"));
        }

        let _guard = ArtifactCache::open(&self.root).try_lock()?;
        let operation = PullOperation {
            request,
            state: State::Queued { reason: None },
            selection: None,
            archive: None,
            preparation: None,
        };
        self.journal.insert(
            operation.request.request_id,
            owner(&operation.request),
            &operation.request.reference.to_string(),
            &operation,
        )?;
        Ok(operation)
    }

    fn queued(&self) -> Result<Vec<PullOperation>> {
        let mut jobs = self.journal.pending::<PullOperation>()?;
        jobs.retain(PullOperation::pending);
        Ok(jobs)
    }

    pub fn poll(&mut self, images: &mut Controller, mut launch: Launch<'_>) -> Result<()> {
        for job in in_turns(self.queued()?) {
            let id = job.request.request_id;
            if let Some(preparation) = job.preparation {
                self.observe_preparation(images, job, preparation)?;
            } else if self.work.contains_key(&id) {
                self.receive(images, job)?;
            } else if let Some(archive) = job.archive.clone() {
                self.import(images, job, &archive)?;
            } else if self.work.len() < MAX_ACQUISITIONS {
                self.launch(launch.reborrow(), job)?;
            }
        }
        Ok(())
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
        images: &mut Controller,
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
        images: &mut Controller,
        job: &PullOperation,
        preparation: PreparationId,
    ) -> Result<()> {
        let reference = &job.request.reference;
        let project = job.request.project.unwrap_or(ProjectId::DEFAULT);
        let owner = self.journal.name_owner(project, &reference.to_string())?;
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
                match images.import_registry(import_request(&job, &archive)) {
                    Ok(prepared) => {
                        job.preparation = Some(prepared.id);
                        job.state = State::Preparing;
                        self.save(&job)?;
                    }
                    Err(error) => {
                        let failure = error.failure(FailureCategory::Unclassified);
                        self.fail(job, failure)?;
                    }
                }

                drop(pins);
                Ok(())
            }
            Event::Failed(failure) => {
                let failure = self.finish(id).err().unwrap_or(failure);
                self.fail(job, failure)
            }
        }
    }

    // A lost handoff retries the same immutable import request.
    fn import(
        &self,
        images: &mut Controller,
        mut job: PullOperation,
        archive: &ObjectSpec,
    ) -> Result<()> {
        let Some(_guard) = ArtifactCache::open(&self.root).lock_if_free()? else {
            return Ok(());
        };
        let prepared = images.import_registry(import_request(&job, archive))?;
        job.preparation = Some(prepared.id);
        job.state = State::Preparing;
        self.save(&job)
    }

    fn launch(&mut self, launch: Launch<'_>, mut job: PullOperation) -> Result<()> {
        let Launch {
            store,
            worker,
            instances,
            key,
        } = launch;
        worker.reserve_acquisitions(self.reservations());
        let waiting = match instances {
            Some(all) => worker.acquisition_wait(all)?,
            None => Some(PendingReason::ReservationsUnavailable),
        };
        if let Some(reason) = waiting {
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
        let credentials = registry_login(
            store,
            key,
            job.request.project.unwrap_or(ProjectId::DEFAULT),
            &job.request.reference,
        )?;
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
                    let failure = error.failure(FailureCategory::Unclassified);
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
    root: &Path,
    client: &RegistryClient,
    job: &PullOperation,
    credentials: Option<Credentials>,
    events: &SyncSender<Event>,
    cancelled: oneshot::Receiver<()>,
) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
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

    use capsid_protocol::ContentDigest;

    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_shutdown_drops_selection_acknowledgements_before_joining_workers() -> Result {
        let root = tempfile::tempdir()?;
        let mut jobs = Puller::open(root.path(), RegistryOptions::default())?;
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
