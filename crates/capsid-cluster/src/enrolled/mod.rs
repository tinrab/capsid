mod management;

use std::{
    fs, future,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use capsid_core::{ErrorReport, diagnostic, sync, units::MIB};
use capsid_error::{Error, Result};
use capsid_placement::{
    node::{Capability, Report},
    reservation::Reservations,
};
use capsid_relocation::capture;
use capsid_volume::{self as volume, Controller as Volumes};
use capsid_worker::Worker;
use capsid_worker_journal::WorkerJournal;
pub(crate) use management::Handle as ManagementHandle;
use tokio::sync::watch;

// How often the worker looks at its supervisors, which tell it nothing.
const RECONCILE_INTERVAL: Duration = Duration::from_millis(100);

// What the worker thread and the loops that talk to the leader tell each other.
#[derive(Clone)]
pub(crate) struct Signals {
    worker: ManagementHandle,

    accepted: watch::Sender<u64>,

    changed: watch::Sender<u64>,
}

impl Signals {
    // The journal may have new commands.
    pub(crate) fn accepted(&self) {
        self.worker.accepted();
        bump(&self.accepted);
    }

    pub(crate) fn watch_accepted(&self) -> Signal {
        Signal(self.accepted.subscribe())
    }

    // Wakes when the worker thread wrote to the journal.
    pub(crate) fn watch_changes(&self) -> Signal {
        Signal(self.changed.subscribe())
    }
}

// What happened since it was made.
pub(crate) struct Signal(watch::Receiver<u64>);

impl Signal {
    pub(crate) async fn wait(mut self) {
        if self.0.changed().await.is_err() {
            future::pending::<()>().await;
        }
    }
}

fn bump(signal: &watch::Sender<u64>) {
    signal.send_modify(|count| *count = count.wrapping_add(1));
}

// How the worker thread ends: a graceful stop shuts management helpers down
// first, and a crash, which tests stage, leaves them for recovery.
enum Stop {
    Graceful,
    #[cfg(test)]
    Crash,
}

pub(crate) struct Enrolled {
    report: Arc<Mutex<Result<Report, Arc<Error>>>>,

    stop: mpsc::SyncSender<Stop>,

    task: Option<thread::JoinHandle<()>>,

    signals: Signals,
}

impl Enrolled {
    pub(crate) fn start(mut worker: Worker) -> Result<Self> {
        let mut intents = WorkerJournal::open(&worker.root.worker_db())?;
        intents.check_execution_history()?;
        let known = intents.list_held_volumes()?;
        let volume_root = worker.root.volumes();
        if volume_root.try_exists()? {
            for entry in fs::read_dir(&volume_root)? {
                let entry = entry?;
                if !known
                    .iter()
                    .any(|volume| entry.file_name() == volume.id.to_string().as_str())
                {
                    return Err(Error::corrupt(
                        "unrecognized worker volume storage; restore accepted catalogue before starting this agent",
                    ));
                }
            }
        }

        let volumes = Volumes::open(&worker.root, worker.mode, worker.drivers.clone())?;
        let reserved = volume::reservations(&worker.root, &intents).ok();
        worker.reserve_volumes(reserved);
        let mut management = management::Coordinator::open(&worker, &intents)?;
        management.poll(&mut worker, &mut intents)?;
        worker.publish_reservations()?;
        let report = Arc::new(Mutex::new(Ok(inspect(&worker)?)));
        let saved = Arc::clone(&report);
        let (stop, stopping) = mpsc::sync_channel(1);
        let (commands, receiving) = mpsc::sync_channel(16);
        let signals = Signals {
            worker: ManagementHandle::new(commands),
            accepted: watch::Sender::new(0),
            changed: watch::Sender::new(0),
        };
        let changed = signals.changed.clone();
        let runtime = Runtime {
            worker,
            intents,
            volumes,
            management,
            changed,
        };
        let task = thread::Builder::new()
            .name("capsid-worker".into())
            .spawn(move || runtime.run(&saved, &stopping, &receiving))?;
        Ok(Self {
            report,
            stop,
            task: Some(task),
            signals,
        })
    }

    pub(crate) fn management(&self) -> ManagementHandle {
        self.signals.worker.clone()
    }

    pub(crate) fn signals(&self) -> &Signals {
        &self.signals
    }

    #[cfg(test)]
    fn crash(mut self) {
        let _ = self.stop.send(Stop::Crash);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }

    pub(crate) fn inspect(&self) -> Result<Report> {
        if self
            .task
            .as_ref()
            .is_none_or(thread::JoinHandle::is_finished)
        {
            return Err(Error::internal("worker runtime stopped unexpectedly"));
        }
        sync::lock(&self.report)
            .as_ref()
            .map(Clone::clone)
            .map_err(|error| {
                Error::failure(error.category(), "worker report failed")
                    .with_source(Arc::clone(error))
            })
    }
}

// What the worker thread owns.
struct Runtime {
    worker: Worker,

    intents: WorkerJournal,

    volumes: Volumes,

    management: management::Coordinator,

    changed: watch::Sender<u64>,
}

impl Runtime {
    // Reconciles until a stop arrives or the handle that sends commands is gone.
    fn run(
        mut self,
        report: &Mutex<Result<Report, Arc<Error>>>,
        stopping: &mpsc::Receiver<Stop>,
        commands: &mpsc::Receiver<management::Message>,
    ) {
        let mut version = None;
        loop {
            if let Ok(stop) = stopping.try_recv() {
                if matches!(stop, Stop::Graceful) {
                    self.management
                        .shutdown(&mut self.worker, &mut self.intents);
                }

                break;
            }

            *sync::lock(report) = self.reconcile().map_err(Arc::new);
            let current = self.intents.version().ok();
            if current.is_none() || current != version {
                version = current;
                bump(&self.changed);
            }

            match commands.recv_timeout(RECONCILE_INTERVAL) {
                Ok(management::Message::Accepted) | Err(mpsc::RecvTimeoutError::Timeout) => {}
                Ok(management::Message::Management(command)) => {
                    self.management
                        .dispatch(command, &mut self.worker, &mut self.intents);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    // One pass over management, checkpoints, volumes, and instances; returns the
    // node report the controller reads next.
    fn reconcile(&mut self) -> Result<Report> {
        let (worker, intents) = (&mut self.worker, &mut self.intents);
        if let Err(error) = self.management.poll(worker, intents) {
            diagnostic::error!("worker management cleanup: {}", error.report());
        }

        if let Err(error) = capture::poll_worker(&worker.root, worker.keys(), intents) {
            diagnostic::error!("worker checkpoints: {}", error.report());
        }

        let volume_result = poll_volumes(&mut self.volumes, worker, intents);
        let reserved = volume::reservations(&worker.root, &*intents).ok();
        worker.reserve_volumes(reserved);
        if let Err(error) = volume_result {
            diagnostic::error!("worker volume reconciliation: {}", error.report());
        }

        let reconciled = worker.reconcile().and_then(|()| worker.collect_history());
        worker.publish_reservations()?;
        reconciled?;
        inspect(worker)
    }
}

fn inspect(worker: &Worker) -> Result<Report> {
    let mut report = worker.inspect_node()?;
    if volume::check_backend(&worker.root).is_ok() {
        report.capabilities.insert(Capability::Volumes);
    }
    Ok(report)
}

fn poll_volumes(
    jobs: &mut Volumes,
    worker: &mut Worker,
    intents: &mut WorkerJournal,
) -> Result<()> {
    let all = intents.list_execution_instances()?;
    let root = worker.root.clone();
    jobs.poll_admitted(intents, |volume, volumes| {
        let total = volumes
            .iter()
            .try_fold(Reservations::default(), |total, volume| {
                Ok::<_, Error>(total + volume::reservation(&root, volume)?)
            })?;
        let own = volume::reservation(&root, volume)?;
        worker.reserve_volumes(Some(Reservations {
            memory_mib: total.memory_mib.saturating_sub(own.memory_mib),
            disk_bytes: total.disk_bytes.saturating_sub(own.disk_bytes),
            ..Reservations::default()
        }));
        let result = worker
            .admit_volume(own.disk_bytes.div_ceil(MIB), &all)
            .is_ok();
        worker.reserve_volumes(Some(total));
        Ok(result)
    })
}

impl Drop for Enrolled {
    fn drop(&mut self) {
        let _ = self.stop.try_send(Stop::Graceful);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}
