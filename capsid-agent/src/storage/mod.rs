mod api;
mod host;

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use capsid_core::{Category, ErrorReport, diagnostic, retry::Backoff, sync::lock};
use capsid_durable_sqlite::{Database, Error as StorageError, Meta, discard};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    durable::{Commit, SandboxSeat},
    time::UnixMillis,
};

pub(crate) use self::{
    api::{serve, serves},
    host::Gateway,
};

// Where a durable sandbox's database lives: the sandbox's own disk, never a
// volume, since the replicas hold the truth and a new sandbox loads it.
const DIRECTORY: &str = ".capsid-durable";

const DATABASE: &str = "database.sqlite";

// How long the agent waits before it asks again for storage that its worker
// doesn't serve yet, as before the worker's routes seat the sandbox.
const OPEN_DELAY: Duration = Duration::from_millis(500);

// A due alarm that its sandbox didn't take is delivered again after this,
// doubled each time, and dropped after `ALARM_ATTEMPTS` tries.
const ALARM_DELAY: Duration = Duration::from_secs(2);

const ALARM_ATTEMPTS: u32 = 6;

// The alarm loop looks at the alarm at least this often.
const ALARM_INTERVAL: Duration = Duration::from_secs(60);

// What the guest agent needs of its worker for the storage of a durable
// sandbox: the gateway on the host, or a fake in tests.
pub(crate) trait Host: Send + Sync + 'static {
    fn seat(&self) -> Result<SandboxSeat>;

    fn load(&self) -> Result<Loaded>;

    // Answers once a majority of the key's replicas hold the commit.
    fn commit(&self, commit: &Commit) -> Result<()>;

    // Tells the worker the alarm the storage holds as it opens.
    fn note_alarm(&self, alarm_at: Option<UnixMillis>) -> Result<()>;

    // Delivers the due alarm to the sandbox's class port in turn with its
    // requests, and answers with the application's status.
    fn deliver_alarm(&self) -> Result<u16>;
}

// The key's database as its replicas hold it, if it holds anything, and the
// sequence of the commit the next one follows.
pub(crate) struct Loaded {
    pub(crate) database: Option<Vec<u8>>,

    pub(crate) sequence: u64,
}

struct Opened {
    seat: SandboxSeat,

    database: Database,

    // The sequence of the last commit the replicas acknowledged.
    sequence: u64,
}

// The storage of the durable sandbox this agent runs in: a SQLite database
// on the sandbox's disk whose every write the key's replicas hold before it
// is answered. Reads are local. A commit that fails drops the database,
// which loads again from the replicas on the next request.
pub(crate) struct Storage {
    host: Box<dyn Host>,

    path: PathBuf,

    state: Mutex<Option<Opened>>,

    // Set and signalled when the alarm may have changed.
    alarm_changed: Mutex<bool>,

    alarm_signal: Condvar,

    alarms_started: AtomicBool,
}

impl Storage {
    pub(crate) fn new(host: Box<dyn Host>, root: &Path) -> Arc<Self> {
        Arc::new(Self {
            host,
            path: root.join(DIRECTORY).join(DATABASE),
            state: Mutex::new(None),
            alarm_changed: Mutex::new(false),
            alarm_signal: Condvar::new(),
            alarms_started: AtomicBool::new(false),
        })
    }

    // Starts the thread that opens the storage and delivers its alarm when it
    // is due; once is enough, and a start that failed may be tried again.
    pub(crate) fn start_alarms(self: &Arc<Self>) -> Result<()> {
        if self.alarms_started.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        let storage = Arc::clone(self);
        let started = thread::Builder::new()
            .name("durable-alarms".into())
            .spawn(move || storage.run_alarms());
        if let Err(error) = started {
            self.alarms_started.store(false, Ordering::Release);
            return Err(error.into());
        }
        Ok(())
    }

    fn opened<'a>(&self, state: &'a mut MutexGuard<'_, Option<Opened>>) -> Result<&'a mut Opened> {
        if state.is_none() {
            **state = Some(self.open()?);
            self.signal_alarm();
        }

        state
            .as_mut()
            .ok_or_else(|| Error::internal("the durable's storage did not open"))
    }

    // Claims the key at its replicas through the worker, which fences the
    // key's older sandboxes, and opens the newest database they hold.
    fn open(&self) -> Result<Opened> {
        let seat = self.host.seat()?;
        let loaded = self.host.load()?;
        discard(&self.path).map_err(stored)?;
        if let Some(directory) = self.path.parent() {
            fs::create_dir_all(directory)?;
        }

        let mut opened = if let Some(bytes) = loaded.database {
            fs::write(&self.path, bytes)?;
            let (database, _) = Database::open(&self.path, seat.storage_mib).map_err(stored)?;
            Opened {
                seat,
                database,
                sequence: loaded.sequence,
            }
        } else {
            // A new key, or one made again after its removal: its schema is
            // its first commit, which carries every page.
            let database = Database::create(&self.path, seat.storage_mib).map_err(stored)?;
            let mut opened = Opened {
                seat,
                database,
                sequence: loaded.sequence,
            };
            self.commit(&mut opened)?;
            opened
        };
        let alarm = opened.database.alarm().map_err(stored)?;
        self.host.note_alarm(alarm.map(UnixMillis::from_ms))?;
        // A database the replicas sent is whole; nothing in it is waiting.
        opened.database.checkpoint().map_err(stored)?;
        Ok(opened)
    }

    // Commits the open transaction, if it wrote, as the next commit of the
    // key, and answers once a majority of the replicas hold it.
    fn commit(&self, opened: &mut Opened) -> Result<()> {
        let meta = Meta {
            sequence: opened.sequence + 1,
            generation: opened.seat.generation,
        };
        let Some(frames) = opened.database.finish(meta).map_err(stored)? else {
            return Ok(());
        };
        let commit = Commit {
            class: opened.seat.class,
            shard: opened.seat.shard,
            generation: opened.seat.generation,
            key: opened.seat.key.clone(),
            sequence: meta.sequence,
            page_size: opened.database.page_size(),
            size_pages: frames.size_pages,
            pages: frames.pages,
            alarm_at: opened
                .database
                .alarm()
                .map_err(stored)?
                .map(UnixMillis::from_ms),
        };
        // A project over its `durable_mib` quota stays 507, so the sandbox
        // sees why; anything else is the replicas'.
        self.host.commit(&commit).map_err(|error| {
            if error.category() == Category::StorageFull {
                return error;
            }
            Error::busy("the durable's replicas did not take the write").with_source(error)
        })?;
        opened.sequence = meta.sequence;
        opened.database.checkpoint().map_err(stored)?;
        self.signal_alarm();
        Ok(())
    }

    fn reset(&self, state: &mut Option<Opened>) {
        *state = None;
        if let Err(error) = discard(&self.path) {
            diagnostic::warning!("durable storage: {}", error.report());
        }
    }

    // Runs `work` in one transaction and answers once what it wrote is
    // durable. A failure that leaves the database in doubt, or a commit
    // that failed, drops the local database.
    fn write<T>(&self, work: impl FnOnce(&mut Database) -> Result<T, StorageError>) -> Result<T> {
        let mut state = lock(&self.state);
        let opened = self.opened(&mut state)?;
        opened.database.begin().map_err(stored)?;
        let value = match work(&mut opened.database) {
            Ok(value) => value,
            Err(error) => {
                let critical = error.is_critical();
                let rolled = opened.database.rollback();
                if critical || rolled.is_err() {
                    self.reset(&mut state);
                }
                return Err(stored(error));
            }
        };
        if let Err(error) = self.commit(opened) {
            self.reset(&mut state);
            return Err(error);
        }
        Ok(value)
    }

    fn read<T>(&self, work: impl FnOnce(&Database) -> Result<T, StorageError>) -> Result<T> {
        let mut state = lock(&self.state);
        let opened = self.opened(&mut state)?;
        work(&opened.database).map_err(stored)
    }

    fn signal_alarm(&self) {
        *lock(&self.alarm_changed) = true;
        self.alarm_signal.notify_all();
    }

    // Waits until the alarm may have changed, or `timeout` passes.
    fn wait_alarm(&self, timeout: Duration) {
        let changed = lock(&self.alarm_changed);
        let (mut changed, _) = self
            .alarm_signal
            .wait_timeout_while(changed, timeout.min(ALARM_INTERVAL), |changed| !*changed)
            .unwrap_or_else(PoisonError::into_inner);
        *changed = false;
    }

    fn run_alarms(&self) {
        let mut delivery = Delivery::new(None);
        loop {
            match self.alarm_step(&mut delivery, Instant::now()) {
                Ok(wait) => self.wait_alarm(wait),
                Err(error) => {
                    if !error.is_not_found() {
                        diagnostic::warning!("durable alarm: {}", error.report());
                    }

                    self.wait_alarm(OPEN_DELAY);
                }
            }
        }
    }

    // Delivers the alarm if it is due, and answers how long to wait before
    // the next step.
    fn alarm_step(&self, delivery: &mut Delivery, now: Instant) -> Result<Duration> {
        let alarm = self.read(Database::alarm)?;
        if alarm != delivery.alarm {
            *delivery = Delivery::new(alarm);
        }

        let Some(at) = alarm else {
            return Ok(ALARM_INTERVAL);
        };
        let due_at = UnixMillis::from_ms(at);
        let wall = UnixMillis::now();
        if !due_at.reached_by(wall) {
            return Ok(due_at.duration_since(wall));
        }

        if let Some(retry) = delivery.retry
            && retry > now
        {
            return Ok(retry - now);
        }

        let delivered = match self.host.deliver_alarm() {
            Ok(status) => (200..300).contains(&status),
            Err(error) => {
                diagnostic::warning!("durable alarm delivery: {}", error.report());
                false
            }
        };
        if !delivered {
            delivery.attempts += 1;
            if delivery.attempts < ALARM_ATTEMPTS {
                let wait = delivery.backoff.next();
                delivery.retry = Some(now + wait);
                return Ok(wait);
            }
        }

        // Delivered, or given up on: cleared, unless the application set
        // another meanwhile.
        self.write(|database| {
            if database.alarm()? == Some(at) {
                database.set_alarm(None)?;
            }
            Ok(())
        })?;
        Ok(Duration::ZERO)
    }

    pub(crate) fn alarm(&self) -> Result<Option<u64>> {
        self.read(Database::alarm)
    }

    pub(crate) fn set_alarm(&self, alarm: Option<u64>) -> Result<()> {
        self.write(|database| database.set_alarm(alarm))
    }
}

// The alarm the loop is delivering, how often it tried, and when it tries
// again.
struct Delivery {
    alarm: Option<u64>,

    attempts: u32,

    backoff: Backoff,

    retry: Option<Instant>,
}

impl Delivery {
    fn new(alarm: Option<u64>) -> Self {
        Self {
            alarm,
            attempts: 0,
            backoff: Backoff::new(ALARM_DELAY, ALARM_INTERVAL),
            retry: None,
        }
    }
}

// A storage error as the guest API answers it.
fn stored(error: StorageError) -> Error {
    let failure = match error.category() {
        Category::StorageFull => Error::storage_full("the durable's storage is full"),
        Category::InvalidInput => Error::invalid("SQLite refused the statement"),
        Category::TimedOut => Error::timed_out("the statement took too long"),
        _ => Error::internal("the durable's storage failed"),
    };
    failure.with_source(error)
}

#[cfg(test)]
mod tests;
