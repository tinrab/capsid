use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{self, Read},
    path::Path,
    sync::{Arc, Weak, mpsc},
    time::Duration,
};

use cell_model::{AttemptId, time::UnixMillis};
use cell_protocol::ErrorReport;
use tokio_util::sync::CancellationToken;

use crate::{
    diagnostic,
    error::{Error, Result},
    host,
    host::StateLayout,
    image,
    management::{
        self, Controller,
        remote::{self as protocol, Desired, Intent, Observation, State},
    },
    reason,
    runtime::{Channel, ManagementRuntime},
    store::WorkerJournal,
    worker::Worker,
};

const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

const STARTUP_TIMEOUT: Duration = Duration::from_secs(35);
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

const MAX_RUNTIME_MANIFEST_BYTES: u64 = 64 * 1024;

pub(crate) struct Message {
    id: AttemptId,
    operation: Operation,
    reply: mpsc::Sender<Result<Status>>,
}

enum Operation {
    Begin {
        request: cell_protocol::copy::Request,
        owner: Owner,
    },
    Status,
    Close {
        receipt: Option<cell_protocol::copy::Receipt>,
    },
}

struct Owner {
    lifetime: Weak<()>,
    cancel: CancellationToken,
}

impl Owner {
    fn released(&self) -> bool {
        self.lifetime.upgrade().is_none()
    }

    fn closing(&self) -> bool {
        self.released() || self.cancel.is_cancelled()
    }
}

pub(crate) struct Status {
    pub guest: management::State,
    pub confirmed: bool,
}

#[derive(Clone)]
pub(crate) struct Handle {
    sender: mpsc::SyncSender<Message>,
}

impl Handle {
    pub(crate) fn new(sender: mpsc::SyncSender<Message>) -> Self {
        Self { sender }
    }

    fn call(&self, id: AttemptId, operation: Operation) -> Result<Status> {
        let (reply, receive) = mpsc::channel();
        self.sender
            .try_send(Message {
                id,
                operation,
                reply,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => Error::busy("worker management queue is full"),
                mpsc::TrySendError::Disconnected(_) => {
                    Error::internal("worker management queue is closed")
                }
            })?;
        receive
            .recv_timeout(REPLY_TIMEOUT)
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Timeout => {
                    Error::timed_out("worker management response timed out")
                }
                mpsc::RecvTimeoutError::Disconnected => {
                    Error::internal("worker management response channel closed")
                }
            })?
    }

    pub(crate) fn acquire(
        &self,
        id: AttemptId,
        request: cell_protocol::copy::Request,
        cancel: CancellationToken,
    ) -> Result<Session> {
        let lifetime = Arc::new(());
        self.call(
            id,
            Operation::Begin {
                request,
                owner: Owner {
                    lifetime: Arc::downgrade(&lifetime),
                    cancel: cancel.clone(),
                },
            },
        )?;
        Ok(Session {
            id,
            handle: self.clone(),
            cancel,
            _lifetime: lifetime,
        })
    }
}

pub(crate) struct Session {
    id: AttemptId,
    handle: Handle,
    cancel: CancellationToken,
    _lifetime: Arc<()>,
}

impl management::transfer::Control for Session {
    fn ready(&self) -> Result<Channel> {
        Session::ready(self)
    }

    fn finish(&self, receipt: Option<&cell_protocol::copy::Receipt>) -> Result<()> {
        Session::finish(self, receipt)
    }
}

impl Session {
    pub(crate) fn ready(&self) -> Result<Channel> {
        host::poll_until(STARTUP_TIMEOUT, POLL_INTERVAL, || {
            if self.cancel.is_cancelled() {
                return Err(Error::internal("worker management transfer was cancelled"));
            }

            match self.handle.call(self.id, Operation::Status)?.guest {
                management::State::Ready { channel, .. } => Ok(Some(channel)),
                management::State::Terminated { error } => {
                    Err(Error::internal(error.unwrap_or_else(|| {
                        "management guest terminated before transfer".into()
                    })))
                }
                management::State::Pending => Ok(None),
            }
        })?
        .ok_or_else(|| Error::timed_out("worker management startup timed out"))
    }

    pub(crate) fn finish(&self, receipt: Option<&cell_protocol::copy::Receipt>) -> Result<()> {
        self.handle.call(
            self.id,
            Operation::Close {
                receipt: receipt.cloned(),
            },
        )?;
        host::poll_until(STOP_TIMEOUT, POLL_INTERVAL, || {
            let status = self.handle.call(self.id, Operation::Status)?;
            match status.guest {
                management::State::Terminated { error: Some(error) } => Err(Error::internal(error)),
                management::State::Terminated { error: None } if status.confirmed => Ok(Some(())),
                _ => Ok(None),
            }
        })?
        .ok_or_else(|| {
            Error::timed_out(
                "worker management termination and controller acknowledgement timed out",
            )
        })
    }
}

pub(crate) struct Coordinator {
    jobs: Controller,
    owners: HashMap<AttemptId, Owner>,
    recovered: HashSet<AttemptId>,
}

impl Coordinator {
    pub(crate) fn shutdown(&mut self, worker: &mut Worker, journal: &mut WorkerJournal) {
        for owner in self.owners.values() {
            owner.cancel.cancel();
        }

        if let Ok(intents) = journal.list_management_intents() {
            self.recovered
                .extend(intents.iter().map(|intent| intent.id));
        }

        let stopped = host::poll_until(STOP_TIMEOUT, POLL_INTERVAL, || -> Result<Option<()>> {
            if let Err(error) = self.poll(worker, journal) {
                diagnostic::error!("worker management shutdown: {}", error.report());
            }

            Ok(self
                .jobs
                .ids()
                .iter()
                .all(|id| {
                    matches!(
                        self.jobs.state(*id),
                        Ok(management::State::Terminated { .. })
                    )
                })
                .then_some(()))
        });
        if !matches!(stopped, Ok(Some(()))) {
            diagnostic::warning!("worker management shutdown retains pending recovery ownership");
        }
    }

    pub(crate) fn open(worker: &Worker, journal: &WorkerJournal) -> Result<Self> {
        let jobs = Controller::open(
            &worker.root,
            worker.mode,
            worker.paths.clone(),
            None,
            management::Disposal::Retain,
        )?;
        let intents = journal.list_management_intents()?;
        for id in jobs.ids() {
            if !intents
                .iter()
                .any(|intent| intent.id == id && jobs.matches(intent))
            {
                return Err(Error::internal(
                    "management recovery metadata has no matching accepted worker grant",
                ));
            }
        }
        Ok(Self {
            jobs,
            owners: HashMap::new(),
            recovered: intents.iter().map(|intent| intent.id).collect(),
        })
    }

    fn fact(journal: &WorkerJournal, intent: &Intent) -> Result<State> {
        journal
            .list_management_observations(intent.instance)?
            .into_iter()
            .find(|observation| observation.id == intent.id)
            .map(|observation| observation.state)
            .ok_or_else(|| Error::not_found("management ownership not found"))
    }

    fn intent(journal: &WorkerJournal, id: AttemptId) -> Result<Intent> {
        journal
            .list_management_intents()?
            .into_iter()
            .find(|intent| intent.id == id)
            .ok_or_else(|| Error::not_found("management ownership not found"))
    }

    fn status(&self, journal: &WorkerJournal, intent: &Intent) -> Result<Status> {
        let fact = Self::fact(journal, intent)?;
        let guest = match fact {
            State::Terminated { error, .. } | State::Released { error, .. } => {
                management::State::Terminated { error }
            }
            _ if self.jobs.ids().contains(&intent.id) => self.jobs.state(intent.id)?,
            _ => management::State::Pending,
        };
        Ok(Status {
            guest,
            confirmed: journal.management_confirmed(intent.id)?,
        })
    }

    pub(crate) fn dispatch(
        &mut self,
        message: Message,
        worker: &mut Worker,
        journal: &mut WorkerJournal,
    ) {
        let result = (|| {
            let intent = Self::intent(journal, message.id)?;
            match message.operation {
                Operation::Begin { request, owner } => {
                    request.action.validate()?;
                    if owner.closing()
                        || request.version != cell_protocol::VERSION
                        || request.attempt_id != intent.id.to_string()
                        || request.request_id != intent.request.to_string()
                        || protocol::action_digest(&request.action)? != intent.action_digest
                        || intent.desired != Desired::Open
                        || UnixMillis::now().reached(intent.expires_ms)
                        || Self::fact(journal, &intent)?.terminated()
                    {
                        return Err(Error::denied(
                            "management attachment differs from its live grant",
                        ));
                    }

                    if journal.management_started(intent.id)?
                        || self.jobs.ids().contains(&intent.id)
                        || self.owners.contains_key(&intent.id)
                    {
                        return Err(Error::conflict(
                            "management helper already has a body or prior launch",
                        ));
                    }

                    let instance = journal.find_execution_instance(intent.instance)?;
                    let runtime = load_runtime(&worker.root, &intent)?;
                    worker.reserve_auxiliary(Some(self.jobs.reservations()?));
                    self.jobs.start_authorized(
                        &instance,
                        &intent,
                        runtime,
                        worker,
                        &journal.list_execution_instances()?,
                    )?;
                    // No launcher runs before both job metadata and this marker are durable.
                    journal.start_management(intent.id)?;
                    self.owners.insert(intent.id, owner);
                }
                Operation::Close { receipt } => {
                    if let Some(receipt) = receipt {
                        journal.record_management_receipt(intent.id, &receipt)?;
                    }
                    if self.jobs.ids().contains(&intent.id) {
                        self.jobs.close(intent.id, management::Disposal::Retain)?;
                    }
                }
                Operation::Status => {}
            }
            self.status(journal, &intent)
        })();
        let _ = message.reply.send(result);
    }

    pub(crate) fn poll(&mut self, worker: &mut Worker, journal: &mut WorkerJournal) -> Result<()> {
        let intents = journal.list_management_intents()?;
        let mut failed = None;
        for intent in &intents {
            if let Err(error) = self.prepare(intent, worker, journal) {
                failed.get_or_insert(error);
            }
        }

        if let Err(error) = self.jobs.poll(worker) {
            failed.get_or_insert(error);
        }

        for intent in &intents {
            if let Err(error) = self.observe(intent, journal) {
                failed.get_or_insert(error);
            }
        }

        self.owners.retain(|id, _| self.jobs.ids().contains(id));
        let reservation = self.jobs.reservations();
        worker.reserve_auxiliary(reservation.as_ref().ok().copied());
        reservation?;
        failed.map_or(Ok(()), Err)
    }

    fn prepare(
        &mut self,
        intent: &Intent,
        worker: &Worker,
        journal: &mut WorkerJournal,
    ) -> Result<()> {
        let fact = Self::fact(journal, intent)?;
        if self.jobs.ids().contains(&intent.id) {
            if !self.jobs.matches(intent) {
                return Err(Error::internal(
                    "management job differs from accepted intent",
                ));
            }

            if !fact.terminated() && !journal.management_started(intent.id)? {
                journal.start_management(intent.id)?;
            }

            let owner = self.owners.get(&intent.id);
            let closing = intent.desired == Desired::Closed
                || UnixMillis::now().reached(intent.expires_ms)
                || owner.is_none_or(Owner::closing)
                || self.recovered.contains(&intent.id);
            if closing {
                let disposal = if fact.terminated() && owner.is_none_or(Owner::released) {
                    management::Disposal::Release
                } else {
                    management::Disposal::Retain
                };
                self.jobs.close(intent.id, disposal)?;
            }
        } else if !fact.terminated() {
            if journal.management_started(intent.id)? {
                return Err(Error::internal(
                    "launched management helper lost its recovery metadata; ownership remains fenced",
                ));
            }
            if self.recovered.contains(&intent.id)
                || intent.desired == Desired::Closed
                || UnixMillis::now().reached(intent.expires_ms)
            {
                // The durable launch marker is false. Refuse contradictory disk evidence.
                for path in [
                    worker.root.attempt(intent.id).into_path_buf(),
                    worker
                        .root
                        .join("jails/firecracker")
                        .join(intent.id.to_string()),
                ] {
                    match fs::symlink_metadata(path) {
                        Ok(_) => {
                            return Err(Error::internal(
                                "unstarted management intent has execution artifacts",
                            ));
                        }
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }

                journal.observe_management(&Observation {
                    id: intent.id,
                    state: State::Terminated {
                        error: None,
                        receipt: journal.get_management_receipt(intent.id)?,
                    },
                })?;
            }
        }
        Ok(())
    }

    fn observe(&mut self, intent: &Intent, journal: &mut WorkerJournal) -> Result<()> {
        let fact = Self::fact(journal, intent)?;
        if self.jobs.ids().contains(&intent.id) {
            let next = match self.jobs.state(intent.id)? {
                management::State::Pending => return Ok(()),
                management::State::Ready { .. } if !fact.terminated() => State::Ready,
                management::State::Ready { .. } => {
                    return Err(Error::internal(
                        "terminal management proof contradicts a live helper",
                    ));
                }
                management::State::Terminated { error } => State::Terminated {
                    error: error.map(|error| reason::truncate(&error)),
                    receipt: journal.get_management_receipt(intent.id)?,
                },
            };
            if !fact.terminated() {
                journal.observe_management(&Observation {
                    id: intent.id,
                    state: next,
                })?;
            }
        } else if let State::Terminated { error, receipt } = fact {
            journal.observe_management(&Observation {
                id: intent.id,
                state: State::Released { error, receipt },
            })?;
        }
        Ok(())
    }
}

fn load_runtime(root: &Path, intent: &Intent) -> Result<Option<ManagementRuntime>> {
    let Some(id) = &intent.runtime_image else {
        return Ok(None);
    };
    let directory = root.join("images").join(id);
    let path = directory.join("prepared.json");
    let mut bytes = Vec::new();
    File::open(&path)?
        .take(MAX_RUNTIME_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_RUNTIME_MANIFEST_BYTES || image::content_id(&bytes) != *id {
        return Err(Error::internal(
            "management runtime manifest identity differs from its grant",
        ));
    }
    Ok(Some(image::management_runtime(&directory, &bytes)?))
}

#[cfg(test)]
mod tests;
