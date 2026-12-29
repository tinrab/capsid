mod body_ops;
mod clients;
mod durable;
mod durable_ops;
mod failure;
mod heap;
mod isolate;
mod kept;
mod limits;
mod modules;
pub(crate) mod objects;
mod ops;
mod rejections;
mod state;

use std::{
    collections::{HashMap, HashSet, VecDeque, hash_map::Entry},
    fs,
    hash::{DefaultHasher, Hash, Hasher},
    mem,
    path::PathBuf,
    sync::{Arc, Mutex, Once},
    thread,
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport, IgnoreNotFound as _, diagnostic, len_u64, sync::lock};
use capsid_model::script::LoadedVersion;
use capsid_protocol::{ContentDigest, DurableClassId};
pub(crate) use failure::LoadError;
pub(crate) use heap::{Heap, host_budget_mib};
pub(crate) use limits::Breach;
pub(crate) use state::{Invocation, Log, LogLine};
use tokio::{
    runtime,
    sync::{mpsc, oneshot},
    task::LocalSet,
    time,
};
use v8::V8;

use crate::{
    alarms::Note,
    body::Body,
    conversion::to_usize,
    error::{Error, Result},
    executor::{
        clients::Clients,
        isolate::{Input, ScriptIsolate},
        limits::Watchdog,
        objects::{DATABASES, Object, Objects, Queued},
        state::{AlarmMark, Completion, Links, Signal, State, Wake},
    },
    guest::Api,
    invocation::{
        Address, Answer, Call, Encoded, Event, Leaving, ObjectEvent, ObjectName, Outcome, Record,
    },
    meters::Meters,
    sockets::Sockets,
    storage::Committer,
};

// CPU time a version may use to evaluate its modules.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(1);

// Isolates one executor keeps; the least recently used idle one goes first.
const MAX_ISOLATES: usize = 64;

// How often an executor drops invocations past their deadline and objects
// past their idle time.
const SWEEP_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) enum Job {
    Invoke {
        version: Arc<LoadedVersion>,

        event: Event,

        reply: oneshot::Sender<Answer>,
    },

    // An event of the object at `address`, whose class `version`'s script
    // exports.
    Durable {
        version: Arc<LoadedVersion>,

        address: Address,

        event: ObjectEvent,

        reply: oneshot::Sender<Answer>,
    },

    // Whether the object `name` is in memory, on the executor of `version`'s
    // script.
    Inspect {
        version: Arc<LoadedVersion>,

        name: ObjectName,

        reply: oneshot::Sender<bool>,
    },

    // Loads a version to check it, and keeps its isolate.
    Validate {
        version: Arc<LoadedVersion>,

        reply: oneshot::Sender<Result<(), LoadError>>,
    },
}

impl Job {
    fn version(&self) -> &LoadedVersion {
        match self {
            Self::Invoke { version, .. }
            | Self::Durable { version, .. }
            | Self::Inspect { version, .. }
            | Self::Validate { version, .. } => version,
        }
    }
}

// What durable objects need from outside the executors.
pub(crate) struct Durables {
    // Object databases go under `<root>/durables`.
    pub(crate) root: PathBuf,

    pub(crate) committer: Arc<dyn Committer>,

    pub(crate) calls: mpsc::UnboundedSender<Call>,

    pub(crate) sockets: Arc<Sockets>,

    pub(crate) alarms: mpsc::UnboundedSender<Note>,

    pub(crate) api: Api,
}

// A shard of a durable class.
pub(crate) type Shard = (DurableClassId, u16);

// What an executor gets from the host.
enum Order {
    Run(Box<Job>),

    // The shards this host owns now, with any others gone.
    Keep(Arc<HashSet<Shard>>),
}

// The executor threads. Every version of a script runs on the same one,
// which owns their isolates and the script's objects; V8 isolates do not
// move between threads, and an object moves between versions only within
// its thread. An isolate belongs to one build of a version, which has the
// secrets of the time in its `env`.
pub(crate) struct Pool {
    senders: Vec<mpsc::UnboundedSender<Order>>,

    pub(crate) meters: Arc<Meters>,
}

impl Pool {
    // Starts V8, once per process, and `executors` threads.
    pub(crate) fn start(executors: usize, heap: Heap, durables: Durables) -> Result<Self> {
        static PLATFORM: Once = Once::new();
        PLATFORM.call_once(|| {
            let platform = v8::new_default_platform(0, false).make_shared();
            V8::initialize_platform(platform);
            V8::initialize();
        });
        // What an earlier process kept is no one's to count or remove later.
        fs::remove_dir_all(durables.root.join(DATABASES)).ignore_not_found()?;
        let watchdog = Watchdog::start(executors)?;
        let heap = Arc::new(heap);
        let meters = Arc::new(Meters::new());
        let mut senders = Vec::with_capacity(executors);
        for slot in 0..executors {
            let (sender, orders) = mpsc::unbounded_channel();
            let shared = Shared {
                watchdog: Arc::clone(&watchdog),
                heap: Arc::clone(&heap),
                meters: Arc::clone(&meters),
                root: durables.root.clone(),
                committer: Arc::clone(&durables.committer),
                calls: durables.calls.clone(),
                sockets: Arc::clone(&durables.sockets),
                alarms: durables.alarms.clone(),
                api: durables.api.clone(),
            };
            thread::Builder::new()
                .name(format!("isolate executor {slot}"))
                .spawn(move || run(slot, orders, shared))?;
            senders.push(sender);
        }
        Ok(Self { senders, meters })
    }

    // Runs `job` and waits for what it replies.
    pub(crate) async fn ask<T>(&self, job: impl FnOnce(oneshot::Sender<T>) -> Job) -> Result<T> {
        let (reply, answer) = oneshot::channel();
        self.submit(job(reply))?;
        answer.await.map_err(|error| stopped().with_source(error))
    }

    // Runs `event` with `version` and waits for how it ended.
    pub(crate) async fn invoke(&self, version: Arc<LoadedVersion>, event: Event) -> Result<Answer> {
        self.ask(|reply| Job::Invoke {
            version,
            event,
            reply,
        })
        .await
    }

    fn submit(&self, job: Job) -> Result<()> {
        let mut hasher = DefaultHasher::new();
        job.version().script.hash(&mut hasher);
        let slot = to_usize(
            hasher.finish() % len_u64(self.senders.len()),
            "executor slot",
        )?;
        // no-slop-allow: no-discarded-error -- it carries only the order that was not sent
        self.senders[slot]
            .send(Order::Run(Box::new(job)))
            .map_err(|_| stopped())
    }

    // Has objects of every other shard than `owned` let go of their clients.
    pub(crate) fn keep(&self, owned: HashSet<Shard>) {
        let owned = Arc::new(owned);
        for sender in &self.senders {
            let _ = sender.send(Order::Keep(Arc::clone(&owned)));
        }
    }
}

fn stopped() -> Error {
    Error::internal("the script executor stopped")
}

// What every executor thread shares.
struct Shared {
    watchdog: Arc<Watchdog>,

    heap: Arc<Heap>,

    meters: Arc<Meters>,

    root: PathBuf,

    committer: Arc<dyn Committer>,

    calls: mpsc::UnboundedSender<Call>,

    sockets: Arc<Sockets>,

    alarms: mpsc::UnboundedSender<Note>,

    api: Api,
}

fn run(slot: usize, orders: mpsc::UnboundedReceiver<Order>, shared: Shared) {
    let Shared {
        watchdog,
        heap,
        meters,
        root,
        committer,
        calls,
        sockets,
        alarms,
        api,
    } = shared;
    // no-slop-allow: no-runtime-builder -- each executor thread owns the runtime its V8 isolates run on
    let started = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(Error::from)
        .and_then(|runtime| Ok((runtime, Clients::create(api)?)));
    let (runtime, clients) = match started {
        Ok(started) => started,
        Err(error) => {
            diagnostic::error!(
                "capsid-isolate: executor {slot} failed to start: {}",
                error.report()
            );
            return;
        }
    };
    let (wakes, woken) = mpsc::unbounded_channel();
    let executor = Executor {
        slot,
        watchdog,
        heap,
        meters,
        clients,
        wakes,
        isolates: HashMap::new(),
        objects: Arc::new(Mutex::new(Objects::new(root, committer, sockets, alarms))),
        calls,
        retry: VecDeque::new(),
        forgotten: Vec::new(),
        attending: false,
    };
    LocalSet::new().block_on(&runtime, executor.serve(orders, woken));
}

// An object's instance that its version's runtime layer drops, unless a
// newer incarnation replaced it already.
struct Forgotten {
    build: ContentDigest,

    name: ObjectName,

    incarnation: u64,
}

struct Executor {
    slot: usize,

    watchdog: Arc<Watchdog>,

    heap: Arc<Heap>,

    meters: Arc<Meters>,

    clients: Clients,

    wakes: mpsc::UnboundedSender<Wake>,

    isolates: HashMap<ContentDigest, ScriptIsolate>,

    objects: Arc<Mutex<Objects>>,

    calls: mpsc::UnboundedSender<Call>,

    // Requests that waited for an object that was reset, to run again.
    retry: VecDeque<Job>,

    // Instances to drop from the runtime layer of their version's isolate.
    forgotten: Vec<Forgotten>,

    // Set while the executor works through the objects that need it, so a
    // turn it runs meanwhile leaves its objects to that loop.
    attending: bool,
}

impl Executor {
    async fn serve(
        mut self,
        mut orders: mpsc::UnboundedReceiver<Order>,
        mut woken: mpsc::UnboundedReceiver<Wake>,
    ) {
        let mut sweep = time::interval(SWEEP_INTERVAL);
        loop {
            tokio::select! {
                order = orders.recv() => match order {
                    Some(Order::Run(job)) => self.job(*job),
                    Some(Order::Keep(owned)) => lock(&self.objects).keep(owned),
                    None => break,
                },
                Some(wake) = woken.recv() => self.wake(wake),
                _ = sweep.tick() => self.sweep(),
            }
            self.drain();
        }
    }

    fn job(&mut self, job: Job) {
        match job {
            Job::Inspect { name, reply, .. } => {
                let awake = lock(&self.objects)
                    .table
                    .get(&name)
                    .is_some_and(Object::is_open);
                let _ = reply.send(awake);
            }
            Job::Invoke {
                version,
                event,
                reply,
            } => match event.encode() {
                Ok(event) => self.run(&version, event, reply, None),
                Err(error) => {
                    let _ = reply.send(Answer::Unavailable(unencoded(&error)));
                }
            },
            Job::Durable {
                version,
                address,
                event,
                reply,
            } => self.enqueue(Queued {
                version,
                address,
                event,
                reply,
            }),
            Job::Validate { version, reply } => {
                let result = self.prepare(&version).map(drop);
                let _ = reply.send(result);
            }
        }
    }

    fn wake(&mut self, wake: Wake) {
        match wake {
            Wake::Settled(completion) => self.complete(completion),
            Wake::Acknowledged {
                name,
                sequence,
                result,
            } => self.acknowledged(&name, sequence, result),
            Wake::Loaded { name, result } => self.loaded(&name, result),
        }
    }

    // Delivers what the last step left: dropped instances first, so a request
    // that runs again meets a new one.
    fn drain(&mut self) {
        loop {
            if let Some(forgotten) = self.forgotten.pop() {
                self.forget(&forgotten);
            } else if let Some(job) = self.retry.pop_front() {
                self.job(job);
            } else {
                break;
            }
        }
    }

    // The isolate of `version`, loaded on first use.
    fn prepare(&mut self, version: &LoadedVersion) -> Result<&mut ScriptIsolate, LoadError> {
        if !self.isolates.contains_key(&version.build) {
            self.make_room(version.limits.memory_mib)?;
        }

        let isolate = match self.isolates.entry(version.build.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let memory_mib = u64::from(version.limits.memory_mib);
                let state = State::new(
                    version,
                    Links {
                        wakes: self.wakes.clone(),
                        clients: self.clients.clone(),
                        meters: Arc::clone(&self.meters),
                        objects: Arc::clone(&self.objects),
                        calls: self.calls.clone(),
                    },
                );
                let loaded = isolate::create(version, state).and_then(|raw| {
                    let turn =
                        self.watchdog
                            .enter(self.slot, raw.thread_safe_handle(), STARTUP_TIMEOUT);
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
        if needed > self.heap.budget_mib() {
            return Err(LoadError::Heap {
                memory_mib,
                budget_mib: self.heap.budget_mib(),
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

    fn remove(&mut self, build: &ContentDigest) {
        if let Some(isolate) = self.isolates.remove(build) {
            let memory_mib = isolate
                .with_state(|state| u64::from(state.limits.memory_mib))
                .unwrap_or_default();
            self.heap.release(memory_mib);
        }
    }

    // Drops the least recently used isolate that runs nothing and holds no
    // object; returns whether there was one.
    fn evict(&mut self) -> bool {
        let hosting: Vec<ContentDigest> = lock(&self.objects)
            .table
            .values()
            .map(|object| object.build.clone())
            .collect();
        let idle = self
            .isolates
            .iter()
            .filter_map(|(build, isolate)| {
                let busy = isolate
                    .with_state(|state| !state.invocations.is_empty())
                    .unwrap_or_default()
                    || hosting.contains(build);
                (!busy).then_some((build.clone(), isolate.last_used))
            })
            .min_by_key(|(_, used)| *used)
            .map(|(build, _)| build);
        match idle {
            Some(build) => {
                self.remove(&build);
                true
            }
            None => false,
        }
    }

    // Runs one event in `version`'s isolate as a new invocation, on
    // `object` when it is a durable's event, and as its alarm handler when
    // it carries the alarm's mark.
    fn run(
        &mut self,
        version: &LoadedVersion,
        event: Encoded,
        reply: oneshot::Sender<Answer>,
        object: Option<(ObjectName, Option<AlarmMark>)>,
    ) {
        let Encoded { kind, meta, body } = event;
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
            let mut invocation = Invocation::new(kind, &version.limits, reply);
            if let Some((name, alarm)) = object {
                invocation.object = Some(name);
                if let Some(mark) = alarm {
                    invocation.deadline = invocation.started + mark.wall;
                    invocation.alarm = Some(mark);
                }
            }

            state.invocations.insert(id, invocation);
            let input = match body {
                None => Input::None,
                Some(Body::Whole(bytes)) => Input::Bytes(bytes),
                Some(Body::Stream(stream)) => Input::Source(state.add_source(id, Some(stream))),
            };
            (id, input)
        });
        let Some((id, input)) = registered else {
            return;
        };
        self.turn(&version.build, Some(id), |isolate| {
            isolate.dispatch(Some(id), kind, &meta, input);
        });
    }

    fn complete(&mut self, completion: Completion) {
        let Completion {
            build,
            promise,
            invocation,
            result,
        } = completion;
        self.turn(&build, invocation, |isolate| {
            isolate.settle(promise, result);
        });
    }

    // Runs one turn of `build`'s isolate, if it is still loaded. It may use
    // what is left of its invocation's CPU time, or a whole budget for work
    // no invocation waits on.
    fn turn(
        &mut self,
        build: &ContentDigest,
        invocation: Option<u32>,
        run: impl FnOnce(&ScriptIsolate),
    ) {
        let Some(isolate) = self.isolates.get(build) else {
            return;
        };
        let remaining = isolate
            .with_state(|state| {
                let idle = Duration::from_millis(state.limits.cpu_ms);
                invocation
                    .and_then(|id| state.invocations.get(&id))
                    .map_or(idle, |invocation| {
                        Duration::from_millis(invocation.limits.cpu_ms)
                            .saturating_sub(invocation.cpu)
                    })
            })
            .unwrap_or_default();
        let handle = isolate.handle();
        let turn = self.watchdog.enter(self.slot, handle, remaining);
        run(isolate);
        let (used, breach) = turn.finish();
        let breach = breach.or_else(|| isolate.outgrown().then_some(Breach::Memory));
        self.settle(build, invocation, used, breach);
    }

    // Tells invocation `id` that nobody waits for its answer any more.
    fn leave(&mut self, build: &ContentDigest, id: u32, leaving: Leaving) {
        self.tell(build, Some(id), leaving.encode());
    }

    // Runs an event that nothing answers, about invocation `id` when it is
    // about one.
    fn tell(&mut self, build: &ContentDigest, id: Option<u32>, event: serde_json::Result<Encoded>) {
        match event {
            Ok(Encoded { kind, meta, .. }) => self.turn(build, id, |isolate| {
                isolate.dispatch(id, kind, &meta, Input::None);
            }),
            Err(error) => diagnostic::warning!("capsid-isolate: {}", unencoded(&error)),
        }
    }

    // Ends a turn of `build`'s isolate: commits or rolls back the
    // transactions it opened, applies what it reported, charges its CPU
    // time to `invocation`, and drops the isolate, with every object in it,
    // when it broke a limit.
    fn settle(
        &mut self,
        build: &ContentDigest,
        invocation: Option<u32>,
        used: Duration,
        breach: Option<Breach>,
    ) {
        self.finish_turn(breach.is_none());
        if let Some(isolate) = self.isolates.get(build) {
            let broken = isolate.with_state(|state| apply(state, invocation, used, breach));
            let ended = isolate
                .with_state(|state| mem::take(&mut state.ended))
                .unwrap_or_default();
            for ended in ended {
                self.end_alarm(ended);
            }

            if let (Some(true), Some(breach)) = (broken, breach) {
                self.break_build(build, breach);
                self.remove(build);
            }
        }

        self.attend();
    }

    // Answers and drops invocations whose time ran out, tells those whose
    // client left, and resets or evicts objects whose time ran out.
    fn sweep(&mut self) {
        let now = Instant::now();
        let mut ended = Vec::new();
        let mut left = Vec::new();
        for (build, isolate) in &self.isolates {
            isolate.with_state(|state| {
                expire(state, now);
                ended.append(&mut state.ended);
                let abandoned = state.abandoned(now);
                left.extend(abandoned.into_iter().map(|one| (build.clone(), one)));
            });
        }

        for (build, (id, outcome)) in left {
            let leaving = match outcome {
                Outcome::Timeout => Leaving::TIMED_OUT,
                _ => Leaving::CLIENT,
            };
            self.leave(&build, id, leaving);
        }

        for ended in ended {
            self.end_alarm(ended);
        }

        self.sweep_objects(now);
    }
}

fn unencoded(error: &serde_json::Error) -> String {
    format!("the event could not be encoded: {}", error.report())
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
            Signal::Respond {
                id,
                response,
                outlet,
            } => {
                if let Some(current) = state.invocations.get_mut(&id) {
                    current.status = Some(response.status);
                    current.answered();
                    if outlet.is_some() {
                        current.answer = outlet;
                        current.deadline =
                            Instant::now() + Duration::from_millis(current.limits.stream_ms);
                    }

                    deliver(&state.objects, current, Answer::Response(response));
                }
            }
            Signal::Fail { id, error } => {
                if let Some(current) = state.invocations.get_mut(&id) {
                    // An alarm handler is answered when it ends.
                    if current.alarm.is_none() {
                        deliver(&state.objects, current, Answer::Failed);
                    }

                    current.error = Some(error);
                }
            }
            Signal::Done { id } => {
                if let Some(mut current) = state.end(id) {
                    let ok = current.error.is_none();
                    if let Some(ended) = current.ended_alarm(ok) {
                        state.ended.push(ended);
                    }

                    current.reply(Answer::Completed);
                    if let Some(name) = current.object.clone() {
                        lock(&state.objects).attention.insert(name);
                    }

                    let ended = match current.error {
                        Some(_) => Outcome::Exception,
                        None => Outcome::Ok,
                    };
                    let outcome = current.cut.unwrap_or(ended);
                    Record::finished(&state.script, &state.version, &current, outcome)
                        .emit(&state.meters);
                }
            }
        }
    }

    state.print_outside();
    let Some(breach) = breach else {
        return false;
    };
    let outcome = Outcome::from(breach);
    for (_, mut current) in mem::take(&mut state.invocations) {
        current.reply(Answer::Exceeded(breach));
        current.error = Some(breach.describe().to_owned());
        Record::finished(&state.script, &state.version, &current, outcome).emit(&state.meters);
    }
    true
}

// Answers an invocation, or holds the answer behind its object's output gate
// while a commit made before it is unacknowledged.
fn deliver(objects: &Mutex<Objects>, invocation: &mut Invocation, answer: Answer) {
    if let Some(name) = &invocation.object {
        let mut objects = lock(objects);
        if let Some(object) = objects.table.get_mut(name)
            && object.gate_closed()
            && let Some(reply) = invocation.reply.take()
        {
            object.hold(reply, answer);
            return;
        }
    }

    invocation.reply(answer);
}

fn expire(state: &mut State, now: Instant) {
    let expired: Vec<u32> = state
        .invocations
        .iter()
        .filter(|(_, invocation)| invocation.deadline <= now)
        .map(|(id, _)| *id)
        .collect();
    for id in expired {
        if let Some(mut current) = state.end(id) {
            if let Some(ended) = current.ended_alarm(false) {
                state.ended.push(ended);
            }

            current.reply(Answer::TimedOut);
            current
                .error
                .get_or_insert_with(|| "the invocation ran out of time".to_owned());
            if let Some(name) = current.object.clone() {
                lock(&state.objects).attention.insert(name);
            }

            let outcome = current.cut.unwrap_or(Outcome::Timeout);
            Record::finished(&state.script, &state.version, &current, outcome).emit(&state.meters);
        }
    }
}
