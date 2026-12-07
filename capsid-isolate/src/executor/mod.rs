mod clients;
mod failure;
mod isolate;
mod limits;
mod modules;
mod ops;
mod state;

use std::{
    collections::{HashMap, hash_map::Entry},
    fs,
    hash::{DefaultHasher, Hash, Hasher},
    mem,
    sync::{Arc, Mutex, Once},
    thread,
    time::{Duration, Instant},
};

use capsid_guest::lock;
use capsid_model::script::LoadedVersion;
use capsid_protocol::{ContentDigest, ErrorReport};
pub(crate) use failure::LoadError;
pub(crate) use limits::Breach;
pub(crate) use state::{Invocation, LogLine};
use tokio::{
    sync::{mpsc, oneshot},
    task::LocalSet,
};

use crate::{
    error::{Error, Result},
    executor::{
        clients::Clients,
        isolate::ScriptIsolate,
        limits::Watchdog,
        state::{Completion, Signal, State},
    },
    invocation::{Answer, Event, Outcome, Record},
    meters::Meters,
};

// CPU time a version may use to evaluate its modules.
const STARTUP_CPU: Duration = Duration::from_secs(1);

// Isolates one executor keeps; the least recently used idle one goes first.
const MAX_ISOLATES: usize = 64;

// How often an executor drops invocations past their deadline.
const SWEEP_INTERVAL: Duration = Duration::from_millis(100);

// The share of the host's memory that isolate heaps may hold; the rest is
// for the host itself and for what V8 allocates outside the heap.
const HEAP_PERCENT: u64 = 75;

// The isolate heap budget of a host with `MemTotal` in `/proc/meminfo`.
pub(crate) fn heap_budget_mib() -> Result<u64> {
    let meminfo = fs::read_to_string("/proc/meminfo")?;
    let total_kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
        .ok_or(Error::Invalid("/proc/meminfo has no MemTotal"))?;
    Ok(total_kib / 1024 * HEAP_PERCENT / 100)
}

// The heap that the executors' isolates share: the sum of their memory
// limits stays under the budget.
pub(crate) struct Heap {
    budget_mib: u64,

    held_mib: Mutex<u64>,
}

impl Heap {
    pub(crate) fn new(budget_mib: u64) -> Self {
        Self {
            budget_mib,
            held_mib: Mutex::new(0),
        }
    }

    fn reserve(&self, mib: u64) -> bool {
        let mut held = lock(&self.held_mib);
        if held.saturating_add(mib) > self.budget_mib {
            return false;
        }

        *held += mib;
        true
    }

    fn release(&self, mib: u64) {
        let mut held = lock(&self.held_mib);
        *held = held.saturating_sub(mib);
    }
}

pub(crate) enum Job {
    Invoke {
        version: Arc<LoadedVersion>,

        event: Event,

        reply: oneshot::Sender<Answer>,
    },

    // Loads a version to check it, and keeps its isolate.
    Validate {
        version: Arc<LoadedVersion>,

        reply: oneshot::Sender<Result<(), LoadError>>,
    },
}

// The executor threads. A version always runs on the same one, which owns its
// isolate; V8 isolates do not move between threads.
pub(crate) struct Pool {
    senders: Vec<mpsc::UnboundedSender<Job>>,

    pub(crate) meters: Arc<Meters>,
}

impl Pool {
    // Starts V8, once per process, and `executors` threads.
    pub(crate) fn start(executors: usize, heap: Heap) -> Result<Self> {
        static PLATFORM: Once = Once::new();
        PLATFORM.call_once(|| {
            let platform = v8::new_default_platform(0, false).make_shared();
            v8::V8::initialize_platform(platform);
            v8::V8::initialize();
        });
        let watchdog = Watchdog::start(executors)?;
        let heap = Arc::new(heap);
        let meters = Arc::new(Meters::new());
        let mut senders = Vec::with_capacity(executors);
        for slot in 0..executors {
            let (sender, jobs) = mpsc::unbounded_channel();
            let shared = Shared {
                watchdog: Arc::clone(&watchdog),
                heap: Arc::clone(&heap),
                meters: Arc::clone(&meters),
            };
            thread::Builder::new()
                .name(format!("isolate executor {slot}"))
                .spawn(move || run(slot, jobs, shared))?;
            senders.push(sender);
        }
        Ok(Self { senders, meters })
    }

    pub(crate) fn submit(&self, version: &ContentDigest, job: Job) -> Result<()> {
        let mut hasher = DefaultHasher::new();
        version.hash(&mut hasher);
        let slot = usize::try_from(hasher.finish()).unwrap_or_default() % self.senders.len();
        self.senders[slot].send(job).map_err(|_| Error::Stopped)
    }
}

// What every executor thread shares.
struct Shared {
    watchdog: Arc<Watchdog>,

    heap: Arc<Heap>,

    meters: Arc<Meters>,
}

fn run(slot: usize, jobs: mpsc::UnboundedReceiver<Job>, shared: Shared) {
    let started = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(Error::from)
        .and_then(|runtime| Ok((runtime, Clients::create()?)));
    let (runtime, clients) = match started {
        Ok(started) => started,
        Err(error) => {
            eprintln!(
                "capsid-isolate: executor {slot} failed to start: {}",
                error.report()
            );
            return;
        }
    };
    let (completions, finished) = mpsc::unbounded_channel();
    let Shared {
        watchdog,
        heap,
        meters,
    } = shared;
    let executor = Executor {
        slot,
        watchdog,
        heap,
        meters,
        clients,
        completions,
        isolates: HashMap::new(),
    };
    LocalSet::new().block_on(&runtime, executor.serve(jobs, finished));
}

struct Executor {
    slot: usize,

    watchdog: Arc<Watchdog>,

    heap: Arc<Heap>,

    meters: Arc<Meters>,

    clients: Clients,

    completions: mpsc::UnboundedSender<Completion>,

    isolates: HashMap<ContentDigest, ScriptIsolate>,
}

impl Executor {
    async fn serve(
        mut self,
        mut jobs: mpsc::UnboundedReceiver<Job>,
        mut finished: mpsc::UnboundedReceiver<Completion>,
    ) {
        let mut sweep = tokio::time::interval(SWEEP_INTERVAL);
        loop {
            tokio::select! {
                job = jobs.recv() => match job {
                    Some(job) => self.job(job),
                    None => break,
                },
                Some(completion) = finished.recv() => self.complete(completion),
                _ = sweep.tick() => self.sweep(),
            }
        }
    }

    fn job(&mut self, job: Job) {
        match job {
            Job::Invoke {
                version,
                event,
                reply,
            } => self.invoke(&version, event, reply),
            Job::Validate { version, reply } => {
                let result = self.prepare(&version).map(drop);
                let _ = reply.send(result);
            }
        }
    }

    // The isolate of `version`, loaded on first use.
    fn prepare(&mut self, version: &LoadedVersion) -> Result<&mut ScriptIsolate, LoadError> {
        if !self.isolates.contains_key(&version.id) {
            self.make_room(version.limits.memory_mib)?;
        }

        let isolate = match self.isolates.entry(version.id.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let memory_mib = u64::from(version.limits.memory_mib);
                let state = State::new(
                    version,
                    self.completions.clone(),
                    self.clients.clone(),
                    Arc::clone(&self.meters),
                );
                let loaded = isolate::create(version, state).and_then(|raw| {
                    let turn = self
                        .watchdog
                        .enter(self.slot, raw.thread_safe_handle(), STARTUP_CPU);
                    let loaded = ScriptIsolate::load(raw, version);
                    let (_, breach) = turn.finish();
                    match breach {
                        Some(Breach::Cpu) => Err(LoadError::StartupCpu),
                        Some(Breach::Memory) => Err(LoadError::Memory),
                        None => loaded,
                    }
                });
                match loaded {
                    Ok(loaded) => entry.insert(loaded),
                    Err(error) => {
                        self.heap.release(memory_mib);
                        return Err(error);
                    }
                }
            }
        };
        isolate.last_used = Instant::now();
        Ok(isolate)
    }

    // Reserves `memory_mib` of the shared heap for a new isolate, dropping
    // this executor's idle isolates, least recently used first, until it
    // fits and the executor holds fewer than its most.
    fn make_room(&mut self, memory_mib: u32) -> Result<(), LoadError> {
        let needed = u64::from(memory_mib);
        if needed > self.heap.budget_mib {
            return Err(LoadError::Heap {
                memory_mib,
                budget_mib: self.heap.budget_mib,
            });
        }

        loop {
            if self.isolates.len() < MAX_ISOLATES && self.heap.reserve(needed) {
                return Ok(());
            }

            if !self.evict() {
                return Err(LoadError::Busy);
            }
        }
    }

    fn remove(&mut self, version: &ContentDigest) {
        if let Some(isolate) = self.isolates.remove(version) {
            let memory_mib = isolate
                .with_state(|state| u64::from(state.limits.memory_mib))
                .unwrap_or_default();
            self.heap.release(memory_mib);
        }
    }

    // Drops the least recently used isolate that runs nothing; returns
    // whether there was one.
    fn evict(&mut self) -> bool {
        let idle = self
            .isolates
            .iter()
            .filter_map(|(version, isolate)| {
                let busy = isolate
                    .with_state(|state| !state.invocations.is_empty())
                    .unwrap_or_default();
                (!busy).then_some((version.clone(), isolate.last_used))
            })
            .min_by_key(|(_, used)| *used)
            .map(|(version, _)| version);
        match idle {
            Some(version) => {
                self.remove(&version);
                true
            }
            None => false,
        }
    }

    fn invoke(&mut self, version: &LoadedVersion, event: Event, reply: oneshot::Sender<Answer>) {
        let (kind, meta, body) = event.encode();
        let watchdog = Arc::clone(&self.watchdog);
        let slot = self.slot;
        let isolate = match self.prepare(version) {
            Ok(isolate) => isolate,
            Err(error) => {
                Record::failed(version, kind, &error.report().to_string()).emit(&self.meters);
                let _ = reply.send(Answer::Unloadable(error));
                return;
            }
        };
        let registered = isolate.with_state(|state| {
            let id = state.issue_id();
            state
                .invocations
                .insert(id, Invocation::new(kind, &version.limits, reply));
            id
        });
        let Some(id) = registered else {
            return;
        };
        let budget = Duration::from_millis(version.limits.cpu_ms);
        let handle = isolate.handle();
        let turn = watchdog.enter(slot, handle, budget);
        isolate.dispatch(id, kind, &meta, body);
        let (used, breach) = turn.finish();
        self.settle(&version.id, Some(id), used, breach);
    }

    fn complete(&mut self, completion: Completion) {
        let Some(isolate) = self.isolates.get_mut(&completion.version) else {
            return;
        };
        // A turn may use what is left of its invocation's CPU time, or a
        // whole budget for work no invocation waits on.
        let remaining = isolate
            .with_state(|state| {
                let idle = Duration::from_millis(state.limits.cpu_ms);
                completion
                    .invocation
                    .and_then(|id| state.invocations.get(&id))
                    .map_or(idle, |invocation| {
                        Duration::from_millis(invocation.limits.cpu_ms)
                            .saturating_sub(invocation.cpu)
                    })
            })
            .unwrap_or_default();
        let handle = isolate.handle();
        let turn = self.watchdog.enter(self.slot, handle, remaining);
        isolate.settle(completion.promise, completion.result);
        let (used, breach) = turn.finish();
        self.settle(&completion.version, completion.invocation, used, breach);
    }

    // Applies what a turn of `version`'s isolate reported, charges its CPU
    // time to `invocation`, and drops the isolate when it broke a limit.
    fn settle(
        &mut self,
        version: &ContentDigest,
        invocation: Option<u32>,
        used: Duration,
        breach: Option<Breach>,
    ) {
        let Some(isolate) = self.isolates.get(version) else {
            return;
        };
        let broken = isolate.with_state(|state| apply(state, invocation, used, breach));
        if broken == Some(true) {
            self.remove(version);
        }
    }

    // Answers and drops invocations whose time ran out.
    fn sweep(&mut self) {
        let now = Instant::now();
        for isolate in self.isolates.values() {
            isolate.with_state(|state| expire(state, now));
        }
    }
}

// Applies what a turn reported to the invocations waiting on it, and answers
// all of them when the turn broke a limit; true when it did.
fn apply(
    state: &mut State,
    invocation: Option<u32>,
    used: Duration,
    breach: Option<Breach>,
) -> bool {
    if let Some(current) = invocation.and_then(|id| state.invocations.get_mut(&id)) {
        current.cpu = current.cpu.saturating_add(used);
    }

    for signal in mem::take(&mut state.signals) {
        match signal {
            Signal::Respond { id, response } => {
                if let Some(current) = state.invocations.get_mut(&id) {
                    current.status = Some(response.status);
                    current.answer(Answer::Response(response));
                }
            }
            Signal::Fail { id, error } => {
                if let Some(current) = state.invocations.get_mut(&id) {
                    current.answer(Answer::Failed);
                    current.error = Some(error);
                }
            }
            Signal::Done { id } => {
                if let Some(mut current) = state.invocations.remove(&id) {
                    current.answer(Answer::Completed);
                    let outcome = if current.error.is_some() {
                        Outcome::Exception
                    } else {
                        Outcome::Ok
                    };
                    Record::finished(&state.script, &state.version, &current, outcome)
                        .emit(&state.meters);
                }
            }
        }
    }

    let Some(breach) = breach else {
        return false;
    };
    let outcome = Outcome::from(breach);
    for (_, mut current) in mem::take(&mut state.invocations) {
        current.answer(Answer::Exceeded(breach));
        current.error = Some(breach.describe().to_owned());
        Record::finished(&state.script, &state.version, &current, outcome)
                        .emit(&state.meters);
    }
    true
}

fn expire(state: &mut State, now: Instant) {
    let expired: Vec<u32> = state
        .invocations
        .iter()
        .filter(|(_, invocation)| invocation.deadline <= now)
        .map(|(id, _)| *id)
        .collect();
    for id in expired {
        if let Some(mut current) = state.invocations.remove(&id) {
            current.answer(Answer::TimedOut);
            current
                .error
                .get_or_insert_with(|| "the invocation ran out of time".to_owned());
            Record::finished(&state.script, &state.version, &current, Outcome::Timeout)
                .emit(&state.meters);
        }
    }
}
