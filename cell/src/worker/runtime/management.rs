//! Only the worker actor may launch, stop, or collect an accepted helper.

use std::{
    collections::{HashMap, HashSet},
    io,
    path::PathBuf,
    sync::{Arc, Weak, mpsc},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    domain::AttemptId,
    host,
    image::PreparedImage,
    management::{self, Jobs},
    remote_management::{self as protocol, Desired, Intent, Observation, State},
    store::WorkerJournal,
    supervisor::ManagementRuntime,
    worker::Worker,
};

pub(super) struct Message {
    id: AttemptId,
    operation: Operation,
    reply: mpsc::Sender<io::Result<Status>>,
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

pub(super) struct Status {
    pub guest: management::State,
    pub confirmed: bool,
}

#[derive(Clone)]
pub(crate) struct Handle {
    sender: mpsc::SyncSender<Message>,
}

impl Handle {
    pub(super) fn new(sender: mpsc::SyncSender<Message>) -> Self {
        Self { sender }
    }

    fn call(&self, id: AttemptId, operation: Operation) -> io::Result<Status> {
        let (reply, receive) = mpsc::channel();
        self.sender
            .try_send(Message {
                id,
                operation,
                reply,
            })
            .map_err(|error| {
                io::Error::new(
                    if matches!(error, mpsc::TrySendError::Full(_)) {
                        io::ErrorKind::WouldBlock
                    } else {
                        io::ErrorKind::BrokenPipe
                    },
                    "worker management queue is unavailable",
                )
            })?;
        receive
            .recv_timeout(Duration::from_secs(5))
            .map_err(|error| {
                io::Error::new(
                    if error == mpsc::RecvTimeoutError::Timeout {
                        io::ErrorKind::TimedOut
                    } else {
                        io::ErrorKind::BrokenPipe
                    },
                    "worker management response is unavailable",
                )
            })?
    }

    pub(crate) fn acquire(
        &self,
        id: AttemptId,
        request: cell_protocol::copy::Request,
        cancel: CancellationToken,
    ) -> io::Result<Session> {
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

/// Kept by the blocking body until every scratch snapshot has been dropped.
pub(crate) struct Session {
    id: AttemptId,
    handle: Handle,
    cancel: CancellationToken,
    _lifetime: Arc<()>,
}
impl crate::management::transfer::Control for Session {
    fn ready(&self) -> io::Result<PathBuf> {
        Session::ready(self)
    }
    fn finish(&self, receipt: Option<&cell_protocol::copy::Receipt>) -> io::Result<()> {
        Session::finish(self, receipt)
    }
}
impl Session {
    pub(crate) fn ready(&self) -> io::Result<PathBuf> {
        let deadline = Instant::now() + Duration::from_secs(35);
        loop {
            if self.cancel.is_cancelled() {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            match self.handle.call(self.id, Operation::Status)?.guest {
                management::State::Ready { socket, .. } => return Ok(socket),
                management::State::Terminated { error } => {
                    return Err(io::Error::other(error.unwrap_or_else(|| {
                        "management guest terminated before transfer".into()
                    })));
                }
                management::State::Pending => {}
            }
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "worker management startup timed out",
                ));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub(crate) fn finish(&self, receipt: Option<&cell_protocol::copy::Receipt>) -> io::Result<()> {
        self.handle.call(
            self.id,
            Operation::Close {
                receipt: receipt.cloned(),
            },
        )?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let status = self.handle.call(self.id, Operation::Status)?;
            match status.guest {
                management::State::Terminated { error: Some(error) } => {
                    return Err(io::Error::other(error));
                }
                management::State::Terminated { error: None } if status.confirmed => return Ok(()),
                _ => {}
            }
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "worker management termination and controller acknowledgement remain pending",
                ));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

pub(super) struct Coordinator {
    jobs: Jobs,
    owners: HashMap<AttemptId, Owner>,
    recovered: HashSet<AttemptId>,
}

impl Coordinator {
    pub(super) fn shutdown(&mut self, worker: &mut Worker, journal: &mut WorkerJournal) {
        for owner in self.owners.values() {
            owner.cancel.cancel();
        }
        if let Ok(intents) = journal.management_intents() {
            self.recovered
                .extend(intents.iter().map(|intent| intent.id));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Err(error) = self.poll(worker, journal) {
                eprintln!("worker management shutdown: {error}");
            }
            if self.jobs.ids().iter().all(|id| {
                matches!(
                    self.jobs.state(*id),
                    Ok(management::State::Terminated { .. })
                )
            }) {
                break;
            }
            if Instant::now() >= deadline {
                eprintln!("worker management shutdown retains pending recovery ownership");
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    pub(super) fn open(worker: &Worker, journal: &WorkerJournal) -> io::Result<Self> {
        let jobs = Jobs::open(
            &worker.root,
            worker.mode,
            worker.paths.clone(),
            None,
            management::Recovery::Retain,
        )?;
        let intents = journal.management_intents()?;
        for id in jobs.ids() {
            if !intents
                .iter()
                .any(|intent| intent.id == id && jobs.matches(intent))
            {
                return Err(io::Error::other(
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

    fn fact(journal: &WorkerJournal, intent: &Intent) -> io::Result<State> {
        journal
            .management_observations(intent.instance)?
            .into_iter()
            .find(|observation| observation.id == intent.id)
            .map(|observation| observation.state)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "management ownership not found")
            })
    }

    fn intent(journal: &WorkerJournal, id: AttemptId) -> io::Result<Intent> {
        journal
            .management_intents()?
            .into_iter()
            .find(|intent| intent.id == id)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "management ownership not found")
            })
    }

    fn status(&self, journal: &WorkerJournal, intent: &Intent) -> io::Result<Status> {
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

    pub(super) fn dispatch(
        &mut self,
        message: Message,
        worker: &mut Worker,
        journal: &mut WorkerJournal,
    ) {
        let result = (|| {
            let intent = Self::intent(journal, message.id)?;
            match message.operation {
                Operation::Begin { request, owner } => {
                    cell_files::validate_copy_action(&request.action)?;
                    if owner.closing()
                        || request.version != cell_protocol::copy::VERSION
                        || request.attempt_id != intent.id.to_string()
                        || request.request_id != intent.request.to_string()
                        || protocol::action_digest(&request.action)? != intent.action_digest
                        || intent.desired != Desired::Open
                        || host::unix_millis()? >= intent.expires_ms
                        || Self::fact(journal, &intent)?.terminated()
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "management attachment differs from its live grant",
                        ));
                    }
                    if journal.management_started(intent.id)?
                        || self.jobs.ids().contains(&intent.id)
                        || self.owners.contains_key(&intent.id)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            "management helper already has a body or prior launch",
                        ));
                    }
                    let instance = journal.execution_instance(intent.instance)?;
                    let runtime = load_runtime(&worker.root, &intent)?;
                    worker.reserve_auxiliary(Some(self.jobs.reservations()?));
                    self.jobs.start_authorized(
                        &instance,
                        &intent,
                        runtime,
                        worker,
                        &journal.execution_instances()?,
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
                        self.jobs.close(intent.id, false)?;
                    }
                }
                Operation::Status => {}
            }
            self.status(journal, &intent)
        })();
        let _ = message.reply.send(result);
    }

    pub(super) fn poll(
        &mut self,
        worker: &mut Worker,
        journal: &mut WorkerJournal,
    ) -> io::Result<()> {
        let intents = journal.management_intents()?;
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
    ) -> io::Result<()> {
        let fact = Self::fact(journal, intent)?;
        if self.jobs.ids().contains(&intent.id) {
            if !self.jobs.matches(intent) {
                return Err(io::Error::other(
                    "management job differs from accepted intent",
                ));
            }
            if !fact.terminated() && !journal.management_started(intent.id)? {
                journal.start_management(intent.id)?;
            }
            let owner = self.owners.get(&intent.id);
            let closing = intent.desired == Desired::Closed
                || host::unix_millis()? >= intent.expires_ms
                || owner.is_none_or(Owner::closing)
                || self.recovered.contains(&intent.id);
            if closing {
                self.jobs.close(
                    intent.id,
                    fact.terminated() && owner.is_none_or(Owner::released),
                )?;
            }
        } else if !fact.terminated() {
            if journal.management_started(intent.id)? {
                return Err(io::Error::other(
                    "launched management helper lost its recovery metadata; ownership remains fenced",
                ));
            }
            if self.recovered.contains(&intent.id)
                || intent.desired == Desired::Closed
                || host::unix_millis()? >= intent.expires_ms
            {
                // The durable launch marker is false. Refuse contradictory disk evidence.
                for path in [
                    worker.root.join("attempts").join(intent.id.to_string()),
                    worker
                        .root
                        .join("jails/firecracker")
                        .join(intent.id.to_string()),
                ] {
                    match std::fs::symlink_metadata(path) {
                        Ok(_) => {
                            return Err(io::Error::other(
                                "unstarted management intent has execution artifacts",
                            ));
                        }
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
                journal.observe_management(&Observation {
                    id: intent.id,
                    state: State::Terminated {
                        error: None,
                        receipt: journal.management_receipt(intent.id)?,
                    },
                })?;
            }
        }
        Ok(())
    }

    fn observe(&mut self, intent: &Intent, journal: &mut WorkerJournal) -> io::Result<()> {
        let fact = Self::fact(journal, intent)?;
        if self.jobs.ids().contains(&intent.id) {
            let next = match self.jobs.state(intent.id)? {
                management::State::Pending => return Ok(()),
                management::State::Ready { .. } if !fact.terminated() => State::Ready,
                management::State::Ready { .. } => {
                    return Err(io::Error::other(
                        "terminal management proof contradicts a live helper",
                    ));
                }
                management::State::Terminated { error } => State::Terminated {
                    error: error.map(|error| error.chars().take(512).collect()),
                    receipt: journal.management_receipt(intent.id)?,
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

fn load_runtime(root: &std::path::Path, intent: &Intent) -> io::Result<Option<ManagementRuntime>> {
    let Some(id) = &intent.runtime_image else {
        return Ok(None);
    };
    let path = root.join("images").join(id).join("prepared.json");
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(&path)?
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 || crate::image::content_id(&bytes) != *id {
        return Err(io::Error::other(
            "management runtime manifest identity differs from its grant",
        ));
    }
    let image = PreparedImage::load(&path).map_err(io::Error::other)?;
    let asset = |input: &crate::image::VerifiedArtifact| crate::preparation::assets::Asset {
        path: input.path().into(),
        sha256: input.sha256().into(),
        size_bytes: input.size_bytes(),
    };
    Ok(Some(ManagementRuntime {
        kernel: asset(&image.kernel),
        runtime: asset(&image.runtime),
    }))
}

#[cfg(test)]
mod tests;
