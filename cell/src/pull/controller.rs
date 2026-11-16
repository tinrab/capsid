use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread,
};

use cell_protocol::image::{FailureCategory, ImageFailure};
use cell_registry::{Credentials, RegistryClient, RegistryOptions};
use rusqlite::{Connection, params};

use super::{
    ACQUISITION_RESERVATION, MAX_ACQUISITIONS, MAX_PENDING_EVENTS, MAX_QUEUED, PullOperation,
    PullRequest, PullState, Selection, acquire::acquire, get, pending_jobs, registry_login,
};
use crate::{
    controller::Context,
    domain::{Instance, PendingReason, PreparationId, RequestId},
    error::{Category, Result},
    fault,
    preparation::{Availability, Images, ImportRequest, PreparationState},
    secrets::HostKey,
    storage::{ArtifactCache, CacheLock, ObjectSpec, Writer},
    store::{self, Database},
    worker::admission::Reservations,
};

pub(crate) enum Event {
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

pub(crate) struct Controller {
    root: PathBuf,
    connection: Connection,
    client: RegistryClient,
    work: HashMap<RequestId, Work>,
}

impl Controller {
    pub fn open(root: &Path, options: RegistryOptions) -> io::Result<Self> {
        let connection = store::open(&root.join("pulls.db"), Database::Pulls)?;
        Ok(Self {
            root: root.to_owned(),
            connection,
            client: RegistryClient::create(options).map_err(io::Error::other)?,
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

    pub fn start(&mut self, request: PullRequest, images: &Images) -> io::Result<PullOperation> {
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
            >= MAX_QUEUED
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
        context: &mut Context<'_>,
        images: &mut Images,
        instances: Option<&[Instance]>,
        key: Option<&HostKey>,
    ) -> Result<()> {
        for job in pending_jobs(&self.connection)? {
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
                self.launch(context, job, instances, key)?;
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
        job.state = PullState::Failed {
            reason: failure.reason,
            category: failure.category,
        };
        Ok(self.save(&job)?)
    }

    fn observe_preparation(
        &self,
        images: &mut Images,
        mut job: PullOperation,
        preparation: PreparationId,
    ) -> Result<()> {
        let prepared = images.get(preparation)?;
        match prepared.state {
            PreparationState::Ready { image, .. } => {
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
                job.state = PullState::Ready;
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
        images: &mut Images,
        job: &PullOperation,
        preparation: PreparationId,
    ) -> Result<()> {
        let reference = &job.request.reference;
        let owner: String = self
            .connection
            .query_row(
                "SELECT request FROM registry_names WHERE name=?1",
                [reference.to_string()],
                |row| row.get(0),
            )
            .map_err(store::StoreError::from)?;
        if owner == job.request.request_id.to_string() {
            images.publish_registry_name(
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
                images.publish_registry_name(&name, job.request.runtime, preparation)?;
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

    fn receive(&mut self, images: &mut Images, mut job: PullOperation) -> Result<()> {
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
                job.state = PullState::Transferring;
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
                        job.state = PullState::Preparing;
                        self.save(&job)?;
                    }
                    Err(error) => {
                        let failure = ImageFailure::from_io(&error, FailureCategory::Unclassified);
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
        images: &mut Images,
        mut job: PullOperation,
        archive: &ObjectSpec,
    ) -> Result<()> {
        let Some(_guard) = self.try_lock_cache()? else {
            return Ok(());
        };
        let prepared = images.import_registry(import_request(&job, archive))?;
        job.preparation = Some(prepared.id);
        job.state = PullState::Preparing;
        Ok(self.save(&job)?)
    }

    fn launch(
        &mut self,
        context: &mut Context<'_>,
        mut job: PullOperation,
        instances: Option<&[Instance]>,
        key: Option<&HostKey>,
    ) -> Result<()> {
        context.worker.reserve_acquisitions(self.reservations());
        let waiting = match instances {
            Some(all) => context.worker.acquisition_wait(all)?,
            None => Some(PendingReason::ReservationsUnavailable),
        };
        if let Some(reason) = waiting {
            if !matches!(&job.state, PullState::Queued { reason: Some(current) } if *current == reason)
            {
                job.state = PullState::Queued {
                    reason: Some(reason),
                };
                self.save(&job)?;
            }
            return Ok(());
        }

        job.state = if job.selection.is_some() {
            PullState::Transferring
        } else {
            PullState::Resolving
        };
        self.save(&job)?;
        let credentials = registry_login(context.store, key, &job.request.reference)?;
        let id = job.request.request_id;
        let (sender, events) = mpsc::sync_channel(MAX_PENDING_EVENTS);
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let client = self.client.clone();
        let root = self.root.clone();
        let worker = thread::Builder::new()
            .name("cell-registry".into())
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
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        tokio::select! {
            result = acquire(root, client, job, credentials.as_ref(), events) => result,
            _ = cancelled => Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "registry acquisition cancelled during controller shutdown",
            )),
        }
    })
}

fn acquisition_failure(error: &io::Error) -> ImageFailure {
    match error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<cell_registry::Error>())
    {
        Some(cell_registry::Error::Io(inner)) => {
            ImageFailure::from_io(inner, FailureCategory::Unclassified)
        }
        Some(registry) => ImageFailure::new(registry.category(), registry),
        None => ImageFailure::from_io(error, FailureCategory::Unclassified),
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

    use cell_protocol::ContentDigest;

    use super::*;

    #[test]
    fn test_shutdown_drops_selection_acknowledgements_before_joining_workers() -> io::Result<()> {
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
