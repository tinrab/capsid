mod failure;
mod isolate;
mod limits;
mod modules;
mod ops;
mod state;

use std::{
    collections::{HashMap, hash_map::Entry},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{Arc, Once},
    thread,
    time::{Duration, Instant},
};

use capsid_model::script::LoadedVersion;
use capsid_protocol::{ContentDigest, network::BROKER_URL};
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
        isolate::ScriptIsolate,
        limits::Watchdog,
        state::{Clients, Completion, Signal, State},
    },
    invocation::{self, Answer, Event, Record},
};

// CPU time a version may use to evaluate its modules.
const STARTUP_CPU: Duration = Duration::from_secs(1);

// Isolates one executor keeps; the least recently used idle one goes first.
const MAX_ISOLATES: usize = 64;

// How often an executor drops invocations past their deadline.
const SWEEP_INTERVAL: Duration = Duration::from_millis(100);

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
#[derive(Clone)]
pub(crate) struct Pool {
    senders: Arc<Vec<mpsc::UnboundedSender<Job>>>,
}

impl Pool {
    // Starts V8, once per process, and `executors` threads.
    pub(crate) fn start(executors: usize) -> Result<Self> {
        static PLATFORM: Once = Once::new();
        PLATFORM.call_once(|| {
            let platform = v8::new_default_platform(0, false).make_shared();
            v8::V8::initialize_platform(platform);
            v8::V8::initialize();
        });
        let watchdog = Watchdog::start(executors);
        let mut senders = Vec::with_capacity(executors);
        for slot in 0..executors {
            let (sender, jobs) = mpsc::unbounded_channel();
            let watchdog = Arc::clone(&watchdog);
            thread::Builder::new()
                .name(format!("isolate executor {slot}"))
                .spawn(move || run(slot, jobs, watchdog))?;
            senders.push(sender);
        }
        Ok(Self {
            senders: Arc::new(senders),
        })
    }

    pub(crate) fn submit(&self, version: &ContentDigest, job: Job) -> Result<()> {
        let mut hasher = DefaultHasher::new();
        version.hash(&mut hasher);
        let slot = usize::try_from(hasher.finish()).unwrap_or_default() % self.senders.len();
        self.senders[slot]
            .send(job)
            .map_err(|_| Error::Invalid("the script executor stopped".into()))
    }
}

// Each executor has its own HTTP clients, so their connections live on its
// event loop.
fn clients() -> Result<Clients> {
    let roots = roots();
    Ok(Clients {
        follow: client(&roots)?.build()?,
        manual: client(&roots)?
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
    })
}

// The image's CA bundle, which may be absent: reqwest's platform verifier
// refuses to build a client without one, while an empty set only fails HTTPS
// requests.
fn roots() -> Vec<reqwest::Certificate> {
    rustls_native_certs::load_native_certs()
        .certs
        .iter()
        .filter_map(|certificate| reqwest::Certificate::from_der(certificate).ok())
        .collect()
}

// The broker listens on the egress proxy's own address, which is reached
// directly rather than through the proxy, so its host joins `NO_PROXY`.
fn client(roots: &[reqwest::Certificate]) -> Result<reqwest::ClientBuilder> {
    let builder = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only(roots.iter().cloned());
    let Ok(proxy) = std::env::var("HTTP_PROXY") else {
        return Ok(builder);
    };

    let mut bypass = std::env::var("NO_PROXY").unwrap_or_default();
    let broker = std::env::var(BROKER_URL).ok();
    if let Some(host) = broker
        .as_deref()
        .and_then(|value| url::Url::parse(value).ok())
        .and_then(|value| value.host_str().map(str::to_owned))
    {
        bypass.push(',');
        bypass.push_str(&host);
    }

    let proxy = reqwest::Proxy::all(proxy)?.no_proxy(reqwest::NoProxy::from_string(&bypass));
    Ok(builder.proxy(proxy))
}

fn run(slot: usize, jobs: mpsc::UnboundedReceiver<Job>, watchdog: Arc<Watchdog>) {
    let started = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(Error::from)
        .and_then(|runtime| Ok((runtime, clients()?)));
    let (runtime, clients) = match started {
        Ok(started) => started,
        Err(error) => {
            eprintln!("capsid-isolate: executor {slot} failed to start: {error}");
            return;
        }
    };
    let (completions, finished) = mpsc::unbounded_channel();
    let executor = Executor {
        slot,
        watchdog,
        clients,
        completions,
        isolates: HashMap::new(),
    };
    LocalSet::new().block_on(&runtime, executor.serve(jobs, finished));
}

struct Executor {
    slot: usize,

    watchdog: Arc<Watchdog>,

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
            self.evict();
        }

        let isolate = match self.isolates.entry(version.id.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let state = State {
                    key: version.id.clone(),
                    script: version.script.to_string(),
                    limits: version.limits,
                    completions: self.completions.clone(),
                    clients: self.clients.clone(),
                    next_promise: 0,
                    promises: HashMap::new(),
                    invocations: HashMap::new(),
                    signals: Vec::new(),
                    timers: 0,
                };
                let raw = isolate::isolate(version, state)?;
                let turn = self
                    .watchdog
                    .enter(self.slot, raw.thread_safe_handle(), STARTUP_CPU);
                let loaded = ScriptIsolate::load(raw, version);
                let (_, breach) = turn.finish();
                match breach {
                    Some(Breach::Cpu) => return Err(LoadError::StartupCpu),
                    Some(Breach::Memory) => return Err(LoadError::Memory),
                    None => entry.insert(loaded?),
                }
            }
        };
        isolate.last_used = Instant::now();
        Ok(isolate)
    }

    // Drops the least recently used isolate that runs nothing, when the
    // executor holds its most.
    fn evict(&mut self) {
        if self.isolates.len() < MAX_ISOLATES {
            return;
        }

        let idle = self
            .isolates
            .iter_mut()
            .filter_map(|(key, isolate)| {
                let busy = isolate
                    .with_state(|state| !state.invocations.is_empty())
                    .unwrap_or_default();
                (!busy).then_some((key.clone(), isolate.last_used))
            })
            .min_by_key(|(_, used)| *used)
            .map(|(key, _)| key);
        if let Some(key) = idle {
            self.isolates.remove(&key);
        }
    }

    fn invoke(&mut self, version: &LoadedVersion, event: Event, reply: oneshot::Sender<Answer>) {
        let (kind, meta, body) = event.encode();
        let watchdog = Arc::clone(&self.watchdog);
        let slot = self.slot;
        let isolate = match self.prepare(version) {
            Ok(isolate) => isolate,
            Err(error) => {
                Record::failed(version, kind, &error.to_string()).print();
                let _ = reply.send(Answer::Unloadable(error));
                return;
            }
        };
        let registered = isolate.with_state(|state| {
            let id = state.next_promise;
            state.next_promise = state.next_promise.wrapping_add(1);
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
        let Some(isolate) = self.isolates.get_mut(&completion.key) else {
            return;
        };
        // A turn may use what is left of its invocation's CPU time, or a
        // whole budget for work no invocation waits on.
        let remaining = isolate
            .with_state(|state| {
                let budget = Duration::from_millis(state.limits.cpu_ms);
                completion
                    .invocation
                    .and_then(|id| state.invocations.get(&id))
                    .map_or(budget, |invocation| budget.saturating_sub(invocation.cpu))
            })
            .unwrap_or_default();
        let handle = isolate.handle();
        let turn = self.watchdog.enter(self.slot, handle, remaining);
        isolate.settle(completion.promise, completion.result);
        let (used, breach) = turn.finish();
        self.settle(&completion.key, completion.invocation, used, breach);
    }

    // Applies what a turn of `key`'s isolate reported, charges its CPU time
    // to `invocation`, and drops the isolate when it broke a limit.
    fn settle(
        &mut self,
        key: &ContentDigest,
        invocation: Option<u32>,
        used: Duration,
        breach: Option<Breach>,
    ) {
        let Some(isolate) = self.isolates.get(key) else {
            return;
        };
        let broken = isolate.with_state(|state| apply(state, key, invocation, used, breach));
        if broken == Some(true) {
            self.isolates.remove(key);
        }
    }

    // Answers and drops invocations whose time ran out.
    fn sweep(&mut self) {
        let now = Instant::now();
        for (key, isolate) in &self.isolates {
            isolate.with_state(|state| expire(state, key, now));
        }
    }
}

// Applies what a turn reported to the invocations waiting on it, and answers
// all of them when the turn broke a limit; true when it did.
fn apply(
    state: &mut State,
    key: &ContentDigest,
    invocation: Option<u32>,
    used: Duration,
    breach: Option<Breach>,
) -> bool {
    let script = state.script.clone();
    if let Some(current) = invocation.and_then(|id| state.invocations.get_mut(&id)) {
        current.cpu = current.cpu.saturating_add(used);
    }

    for signal in std::mem::take(&mut state.signals) {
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
                    let outcome = invocation::outcome(None, current.error.is_some());
                    Record::finished(&script, key, &current, outcome).print();
                }
            }
        }
    }

    let Some(breach) = breach else {
        return false;
    };
    for (_, mut current) in std::mem::take(&mut state.invocations) {
        current.answer(Answer::Exceeded(breach));
        current.error = Some(breach.describe().to_owned());
        let outcome = invocation::outcome(Some(breach), true);
        Record::finished(&script, key, &current, outcome).print();
    }
    true
}

fn expire(state: &mut State, key: &ContentDigest, now: Instant) {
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
            Record::finished(&state.script, key, &current, "timeout").print();
        }
    }
}
