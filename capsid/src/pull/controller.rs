use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread,
};

use capsid_host::{diagnostic, secret::HostKey};
use capsid_model::{Category, Instance, PendingReason, PreparationId, ProjectId, RequestId};
use capsid_protocol::{
    ErrorReport,
    image::{FailureCategory, ImageFailure},
};
use capsid_registry::{Credentials, RegistryClient, RegistryOptions};
use capsid_store::{ControllerStore, PullJournal, reservation::Reservations};

use super::{
    ACQUISITION_RESERVATION, MAX_ACQUISITIONS, MAX_PENDING_EVENTS, MAX_QUEUED, PullOperation,
    PullRequest, Selection, State, acquire::acquire, get, registry_login,
};
use crate::{controller::Context, preparation::{self, Availability, ImportRequest}, worker::Worker};
use capsid_artifact::{ArtifactCache, CacheLock, ObjectSpec, Writer};
use capsid_fault as fault;
use capsid_error::{self as error, Error, Result};

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    let instances = context.store.list_instances();
    if let Err(error) = &instances {
        diagnostic::error!("registry admission: {}", error.report());
    }

    let Context {
        store,
        worker,
        images,
        pulls,
        secret_key,
        ..
    } = context;
    let launch = Launch {
        store,
        worker,
        instances: instances.as_deref().ok(),
        key: *secret_key,
    };
    pulls.poll(images, launch)
}

// What launching an acquisition needs from the controller context besides the image catalog.
struct Launch<'a> {
    store: &'a mut ControllerStore,
    worker: &'a mut Worker,
    instances: Option<&'a [Instance]>,
    key: Option<&'a HostKey>,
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
    Resolved(Selection, SyncSender<()>),
    Acquired(ObjectSpec, Vec<Writer>),
    Failed(ImageFailure),
}

struct Work {
    worker: thread::JoinHandle<Result<()>>,
    cancel: tokio::sync::oneshot::Sender<()>,
    events: Receiver<Event>,
    pending: Option<Event>,
}

pub(crate) struct Controller {
    root: PathBuf,
    journal: PullJournal,
    client: RegistryClient,
    work: HashMap<RequestId, Work>,
}

impl Controller {
    pub(crate) fn open(root: &Path, options: RegistryOptions) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            journal: PullJournal::open(root)?,
            client: RegistryClient::create(options)?,
            work: HashMap::new(),
        })
    }

    pub(crate) fn reservations(&self) -> Reservations {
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

    pub(crate) fn get(&self, id: RequestId) -> Result<PullOperation> {
        get(&self.journal, id)
    }

    fn save(&self, operation: &PullOperation) -> Result<()> {
        Ok(self.journal.put(operation.request.request_id, operation)?)
    }

    pub(crate) fn start(
        &mut self,
        request: PullRequest,
        images: &preparation::Controller,
    ) -> Result<PullOperation> {
        match self.get(request.request_id) {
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
        if self
            .journal
            .pending::<PullOperation>()?
            .iter()
            .filter(|job| job.pending())
            .count()
            >= MAX_QUEUED
        {
            return Err(Error::busy("registry pull queue is full"));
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
            operation.request.project.unwrap_or(ProjectId::DEFAULT),
            &operation.request.reference.to_string(),
            &operation,
        )?;
        Ok(operation)
    }

    fn poll(&mut self, images: &mut preparation::Controller, mut launch: Launch<'_>) -> Result<()> {
        for job in self.journal.pending::<PullOperation>()? {
            if !job.pending() {
                continue;
            }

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

    fn try_lock_cache(&self) -> Result<Option<CacheLock>> {
        match ArtifactCache::open(&self.root).try_lock() {
            Ok(guard) => Ok(Some(guard)),
            Err(error) if error.category() == Category::Busy => Ok(None),
            Err(error) => Err(error),
        }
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
        images: &mut preparation::Controller,
        mut job: PullOperation,
        preparation: PreparationId,
    ) -> Result<()> {
        let prepared = images.get(preparation)?;
        match prepared.state {
            preparation::State::Ready { image, .. } => {
                let Some(_guard) = self.try_lock_cache()? else {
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
            preparation::State::Failed { reason, category } => {
                self.fail(job, ImageFailure { category, reason })
            }
            preparation::State::Unknown { reason } => self.fail(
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
        images: &mut preparation::Controller,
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

    fn receive(
        &mut self,
        images: &mut preparation::Controller,
        mut job: PullOperation,
    ) -> Result<()> {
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
                let Some(_guard) = self.try_lock_cache()? else {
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
        images: &mut preparation::Controller,
        mut job: PullOperation,
        archive: &ObjectSpec,
    ) -> Result<()> {
        let Some(_guard) = self.try_lock_cache()? else {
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
        worker.admission_mut().acquisitions = self.reservations();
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
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let client = self.client.clone();
        let root = self.root.clone();
        let worker = thread::Builder::new()
            .name("capsid-registry".into())
            .spawn(move || {
                let result =
                    acquire_until_cancelled(&root, &client, &job, credentials, &sender, cancelled)
                        .and_then(|()| fault::point(&root, "pull_worker_finishing", id));
                if let Err(error) = &result {
                    let _ = sender.send(Event::Failed(acquisition_failure(error)));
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

impl Drop for Controller {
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
        runtime: job.request.runtime,
    }
}

fn acquire_until_cancelled(
    root: &Path,
    client: &RegistryClient,
    job: &PullOperation,
    credentials: Option<Credentials>,
    events: &SyncSender<Event>,
    cancelled: tokio::sync::oneshot::Receiver<()>,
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

fn acquisition_failure(error: &Error) -> ImageFailure {
    match error::find::<capsid_registry::Error>(error) {
        Some(capsid_registry::Error::Io(inner)) => {
            ImageFailure::from_io(inner, FailureCategory::Unclassified)
        }
        Some(registry) => ImageFailure::new(registry.category(), registry.report()),
        None => error.failure(FailureCategory::Unclassified),
    }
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
        let mut jobs = Controller::open(root.path(), RegistryOptions::default())?;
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
        let worker = thread::spawn(move || -> error::Result<()> {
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
