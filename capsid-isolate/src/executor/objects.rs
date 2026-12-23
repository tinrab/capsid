// The objects of one executor and their gates.
//
// The gates follow workerd's (`src/workerd/io/io-gate.c++`, Apache-2.0),
// reduced to what one thread needs. The output gate is closed while a commit
// of the object is unacknowledged; what the object sends meanwhile (a
// response, a `fetch`, a call to another object, a socket message) waits for
// every commit made before it, and is dropped if one of those fails. The
// input gate is `ctx.exclusive`: while it runs, new events for the object
// (requests, alarms, socket events) wait in its queue.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_core::ErrorReport as _;
use capsid_model::{script::LoadedVersion, time::UnixMillis};
use capsid_protocol::{ContentDigest, durable::Commit};
use tokio::sync::{mpsc, oneshot};

use crate::{
    alarms::Note,
    executor::{
        Shard,
        kept::{self, Kept},
    },
    invocation::{Address, Answer, ObjectEvent, ObjectName},
    sockets::{Outgoing, Sockets},
    storage::{Committer, Database, StorageError},
};

// The directory of the objects' databases, under the host's data directory.
pub(crate) const DATABASES: &str = "durables";

// How long `ctx.exclusive` may hold an object's events back before the
// object is reset, as workerd limits `blockConcurrencyWhile`.
pub(crate) const EXCLUSIVE_TIMEOUT: Duration = Duration::from_secs(30);

// How long an object's open answers go on once it has to move.
pub(crate) const MOVE_GRACE: Duration = Duration::from_secs(10);

// Why an object's output gate will not open for what waits on it.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct Reset(pub(crate) String);

pub(crate) struct Objects {
    root: PathBuf,

    pub(crate) committer: Arc<dyn Committer>,

    pub(crate) sockets: Arc<Sockets>,

    // Where the alarms that storage holds go, for the host to schedule.
    pub(crate) alarms: mpsc::UnboundedSender<Note>,

    pub(crate) table: HashMap<ObjectName, Object>,

    // The shards this host owns, and the databases of their objects that left
    // memory.
    owned: Arc<HashSet<Shard>>,

    pub(crate) kept: Kept,

    // Objects whose transaction the current turn opened.
    pub(crate) touched: Vec<ObjectName>,

    // Objects whose gates, queue, or failure changed since the executor
    // last looked at them.
    pub(crate) attention: HashSet<ObjectName>,

    next_incarnation: u64,
}

pub(crate) enum Phase {
    // Waiting for the worker's copy of its database.
    Opening,

    Open(Box<Database>),

    // Reset while a commit was on its way; it is forgotten, and its waiting
    // requests run again, once that commit is answered.
    Broken,
}

// An event waiting for its object.
pub(crate) struct Queued {
    pub(crate) version: Arc<LoadedVersion>,

    pub(crate) address: Address,

    pub(crate) event: ObjectEvent,

    pub(crate) reply: oneshot::Sender<Answer>,
}

// A socket message held by the output gate. `after` is set at the end of the
// turn that sent it.
pub(crate) struct Sent {
    after: Option<u64>,

    socket: u64,

    outgoing: Outgoing,
}

// The alarm whose handler runs: the stored time it ran for, and whether the
// handler set or cleared the alarm since, which keeps the stored alarm when
// it succeeds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RunningAlarm {
    pub(crate) at: UnixMillis,

    pub(crate) touched: bool,
}

// A response held by the output gate until commit `after` is acknowledged.
pub(crate) struct Held {
    after: u64,

    reply: oneshot::Sender<Answer>,

    answer: Answer,
}

// An outgoing request held by the output gate. `after` is set at the end of
// the turn that made it, when that turn's commit, if any, is known.
pub(crate) struct Gated {
    after: Option<u64>,

    open: oneshot::Sender<Result<(), Reset>>,
}

pub(crate) struct Exclusive {
    depth: u32,

    pub(crate) deadline: Instant,
}

pub(crate) struct Object {
    pub(crate) address: Address,

    // The version whose isolate holds its instance.
    pub(crate) version: ContentDigest,

    pub(crate) incarnation: u64,

    pub(crate) phase: Phase,

    pub(crate) queue: VecDeque<Queued>,

    pub(crate) exclusive: Option<Exclusive>,

    // The last commit made, and the last one the worker acknowledged.
    pub(crate) committed: u64,

    pub(crate) acknowledged: u64,

    pub(crate) unsent: VecDeque<Commit>,

    pub(crate) sending: Option<u64>,

    pub(crate) held: VecDeque<Held>,

    pub(crate) gated: Vec<Gated>,

    pub(crate) sent: VecDeque<Sent>,

    // The alarm after the last acknowledged commit, as the host's schedule
    // has it, and after the commit on its way.
    pub(crate) alarm: Option<UnixMillis>,

    pub(crate) sending_alarm: Option<UnixMillis>,

    pub(crate) running_alarm: Option<RunningAlarm>,

    // Why the object must be reset after the current turn.
    pub(crate) failure: Option<String>,

    // The failure is a commit that the worker refused because the
    // project's durables are over their quota.
    pub(crate) storage_full: bool,

    pub(crate) used: Instant,

    // Since when a newer version, a deletion, or another host waits for the
    // answers that the object still gives.
    pub(crate) moving: Option<Instant>,
}

impl Objects {
    pub(crate) fn new(
        root: PathBuf,
        committer: Arc<dyn Committer>,
        sockets: Arc<Sockets>,
        alarms: mpsc::UnboundedSender<Note>,
    ) -> Self {
        Self {
            root,
            committer,
            sockets,
            alarms,
            table: HashMap::new(),
            owned: Arc::default(),
            kept: Kept::default(),
            touched: Vec::new(),
            attention: HashSet::new(),
            next_incarnation: 0,
        }
    }

    // `<root>/durables/<class ID>/<shard>/<hex SHA-256 of the key>.db`; keys
    // are hashed to be safe as path components.
    pub(crate) fn path(&self, address: &Address) -> PathBuf {
        let Address {
            class, name, shard, ..
        } = address;
        self.root.join(DATABASES).join(format!(
            "{class}/{shard}/{}.db",
            ContentDigest::of(name.key.as_bytes()).hex()
        ))
    }

    pub(crate) fn address(&self, name: &ObjectName) -> Option<Address> {
        self.table.get(name).map(|object| object.address.clone())
    }

    // Keeps the database of an object that left memory while this host owns
    // its shard.
    pub(crate) fn closed(&mut self, address: &Address) {
        let path = self.path(address);
        let shard = (address.class, address.shard);
        if self.owned.contains(&shard) {
            self.kept.keep(path, shard);
        } else {
            kept::remove(&path);
        }
    }

    pub(crate) fn incarnation(&mut self) -> u64 {
        self.next_incarnation += 1;
        self.next_incarnation
    }

    // Runs `f` on the object's database inside the current turn's
    // transaction. An error after which the database can't be trusted resets
    // the object after the turn.
    pub(crate) fn with_database<R>(
        &mut self,
        name: &ObjectName,
        f: impl FnOnce(&mut Database) -> Result<R, StorageError>,
    ) -> Result<R, StorageError> {
        let Some(object) = self.table.get_mut(name) else {
            return Err(StorageError::Closed);
        };
        let Phase::Open(database) = &mut object.phase else {
            return Err(StorageError::Closed);
        };
        if object.failure.is_some() {
            return Err(StorageError::Closed);
        }

        let result = database.begin().and_then(|opened| {
            if opened {
                self.touched.push(name.clone());
            }
            f(database)
        });
        if let Err(error) = &result
            && error.is_critical()
        {
            object.failure = Some(format!("its storage failed: {}", error.report()));
            self.attention.insert(name.clone());
        }
        result
    }

    // Marks the objects of shards that are not in `owned` as moving, and
    // removes the databases of those that left memory.
    pub(crate) fn keep(&mut self, owned: Arc<HashSet<Shard>>) {
        for object in self.table.values_mut() {
            let Address { class, shard, .. } = object.address;
            if !owned.contains(&(class, shard)) {
                object.moving.get_or_insert_with(Instant::now);
            }
        }

        self.kept.retain(&owned);
        self.owned = owned;
    }

    // A wait for the object's output gate, released after the current turn
    // once every commit made by then is acknowledged.
    pub(crate) fn gate(
        &mut self,
        name: &ObjectName,
    ) -> Option<oneshot::Receiver<Result<(), Reset>>> {
        let object = self.table.get_mut(name)?;
        let (open, wait) = oneshot::channel();
        object.gated.push(Gated { after: None, open });
        self.attention.insert(name.clone());
        Some(wait)
    }

    // The object's alarm as its code sees it: while its handler runs, the
    // alarm it runs for reads as cleared, as in workerd.
    pub(crate) fn alarm(&mut self, name: &ObjectName) -> Result<Option<UnixMillis>, StorageError> {
        let stored = self.with_database(name, |database| database.alarm())?;
        let running = self.table.get(name).and_then(|object| object.running_alarm);
        Ok(match running {
            Some(run) if !run.touched && stored == Some(run.at) => None,
            _ => stored,
        })
    }

    // Sets or clears the object's alarm in the current turn's transaction.
    pub(crate) fn set_alarm(
        &mut self,
        name: &ObjectName,
        at: Option<UnixMillis>,
    ) -> Result<(), StorageError> {
        self.with_database(name, |database| database.set_alarm(at))?;
        if let Some(run) = self
            .table
            .get_mut(name)
            .and_then(|object| object.running_alarm.as_mut())
        {
            run.touched = true;
        }
        Ok(())
    }

    // Queues a message to one of the object's sockets behind its output
    // gate.
    pub(crate) fn send(&mut self, name: &ObjectName, socket: u64, outgoing: Outgoing) {
        if let Some(object) = self.table.get_mut(name) {
            object.sent.push_back(Sent {
                after: None,
                socket,
                outgoing,
            });
            self.attention.insert(name.clone());
        }
    }

    // Starts a `ctx.exclusive` section, which may run inside another.
    pub(crate) fn begin_exclusive(&mut self, name: &ObjectName) {
        let Some(object) = self.table.get_mut(name) else {
            return;
        };
        object
            .exclusive
            .get_or_insert_with(|| Exclusive {
                depth: 0,
                deadline: Instant::now() + EXCLUSIVE_TIMEOUT,
            })
            .depth += 1;
    }

    pub(crate) fn end_exclusive(&mut self, name: &ObjectName) {
        let Some(object) = self.table.get_mut(name) else {
            return;
        };
        if let Some(exclusive) = &mut object.exclusive {
            exclusive.depth = exclusive.depth.saturating_sub(1);
            if exclusive.depth == 0 {
                object.exclusive = None;
            }
        }

        self.attention.insert(name.clone());
    }

    // Ends a section that failed, which resets the object, as a failed
    // `blockConcurrencyWhile` breaks workerd's input gate.
    pub(crate) fn fail_exclusive(&mut self, name: &ObjectName) {
        self.end_exclusive(name);
        if let Some(object) = self.table.get_mut(name) {
            object.failure = Some("its exclusive section failed".to_owned());
        }
    }
}

impl Object {
    pub(crate) fn new(address: Address, version: ContentDigest, incarnation: u64) -> Self {
        Self {
            address,
            version,
            incarnation,
            phase: Phase::Opening,
            queue: VecDeque::new(),
            exclusive: None,
            committed: 0,
            acknowledged: 0,
            unsent: VecDeque::new(),
            sending: None,
            held: VecDeque::new(),
            gated: Vec::new(),
            sent: VecDeque::new(),
            alarm: None,
            sending_alarm: None,
            running_alarm: None,
            failure: None,
            storage_full: false,
            used: Instant::now(),
            moving: None,
        }
    }

    pub(crate) fn is_open(&self) -> bool {
        matches!(self.phase, Phase::Open(_))
    }

    pub(crate) fn gate_closed(&self) -> bool {
        self.acknowledged < self.committed
    }

    // Nothing of the object waits on storage or on its gates.
    pub(crate) fn quiet(&self) -> bool {
        self.unsent.is_empty()
            && self.sending.is_none()
            && self.held.is_empty()
            && self.gated.is_empty()
            && self.sent.is_empty()
            && !self.gate_closed()
    }

    // Holds `answer` until the commits made so far are acknowledged.
    pub(crate) fn hold(&mut self, reply: oneshot::Sender<Answer>, answer: Answer) {
        self.held.push_back(Held {
            after: self.committed,
            reply,
            answer,
        });
    }

    // After a turn: outgoing requests and socket messages of the turn wait
    // for its commit, and whatever the acknowledged commits held back goes
    // out, in order. Returns the socket messages to send.
    pub(crate) fn settle_gates(&mut self) -> Vec<(u64, Outgoing)> {
        let committed = self.committed;
        let acknowledged = self.acknowledged;
        let mut waiting = Vec::with_capacity(self.gated.len());
        for mut gated in self.gated.drain(..) {
            let after = *gated.after.get_or_insert(committed);
            if after <= acknowledged {
                let _ = gated.open.send(Ok(()));
            } else {
                waiting.push(gated);
            }
        }

        self.gated = waiting;
        while self
            .held
            .front()
            .is_some_and(|held| held.after <= acknowledged)
        {
            if let Some(held) = self.held.pop_front() {
                let _ = held.reply.send(held.answer);
            }
        }

        for sent in &mut self.sent {
            sent.after.get_or_insert(committed);
        }

        let mut released = Vec::new();
        while self
            .sent
            .front()
            .is_some_and(|sent| sent.after.is_some_and(|after| after <= acknowledged))
        {
            if let Some(sent) = self.sent.pop_front() {
                released.push((sent.socket, sent.outgoing));
            }
        }
        released
    }

    // Fails everything the gates hold, with `answer` for held responses.
    pub(crate) fn fail_gates(&mut self, reason: &str, answer: impl Fn() -> Answer) {
        for held in self.held.drain(..) {
            let _ = held.reply.send(answer());
        }

        for gated in self.gated.drain(..) {
            let _ = gated.open.send(Err(Reset(reason.to_owned())));
        }

        // Messages behind a commit that failed never leave.
        self.sent.clear();
    }
}
