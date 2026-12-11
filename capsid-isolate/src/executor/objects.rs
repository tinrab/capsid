// The objects of one executor and their gates.
//
// The gates follow workerd's (`src/workerd/io/io-gate.c++`, Apache-2.0),
// reduced to what one thread needs. The output gate is closed while a commit
// of the object is unacknowledged; what the object sends meanwhile (a
// response, a `fetch`, a call to another object) waits for every commit made
// before it, and is dropped if one of those fails. The input gate is
// `ctx.exclusive`: while it runs, new events for the object wait in its
// queue.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_core::ErrorReport as _;
use capsid_model::script::LoadedVersion;
use capsid_protocol::{ContentDigest, durable::Commit};
use tokio::sync::oneshot;

use crate::{
    invocation::{Address, Answer, HttpRequest, ObjectName},
    storage::{Committer, Database, StorageError},
};

// How long `ctx.exclusive` may hold an object's events back before the
// object is reset, as workerd limits `blockConcurrencyWhile`.
pub(crate) const EXCLUSIVE_LIMIT: Duration = Duration::from_secs(30);

// Requests that may wait for one object; more are refused.
pub(crate) const MAX_QUEUED: usize = 128;

// Why an object's output gate will not open for what waits on it.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct Reset(pub(crate) String);

pub(crate) struct Objects {
    root: PathBuf,

    pub(crate) committer: Arc<dyn Committer>,

    pub(crate) table: HashMap<ObjectName, Object>,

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

// A request waiting for its object.
pub(crate) struct Queued {
    pub(crate) version: Arc<LoadedVersion>,

    pub(crate) address: Address,

    pub(crate) request: HttpRequest,

    pub(crate) reply: oneshot::Sender<Answer>,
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

    // Why the object must be reset after the current turn.
    pub(crate) failure: Option<String>,

    pub(crate) used: Instant,
}

impl Objects {
    pub(crate) fn new(root: PathBuf, committer: Arc<dyn Committer>) -> Self {
        Self {
            root,
            committer,
            table: HashMap::new(),
            touched: Vec::new(),
            attention: HashSet::new(),
            next_incarnation: 0,
        }
    }

    // `<root>/durables/<class>/<hex SHA-256 of the key>.db`; class names are
    // already safe as path components, keys are hashed to be.
    pub(crate) fn path(&self, name: &ObjectName) -> PathBuf {
        self.root.join("durables").join(&name.class).join(format!(
            "{}.db",
            ContentDigest::of(name.key.as_bytes()).hex()
        ))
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

    // Starts or ends a `ctx.exclusive` section; one that failed resets the
    // object, as a failed `blockConcurrencyWhile` breaks workerd's input
    // gate.
    pub(crate) fn exclusive(&mut self, name: &ObjectName, begin: bool, failed: bool) {
        let Some(object) = self.table.get_mut(name) else {
            return;
        };
        if begin {
            match &mut object.exclusive {
                Some(exclusive) => exclusive.depth += 1,
                None => {
                    object.exclusive = Some(Exclusive {
                        depth: 1,
                        deadline: Instant::now() + EXCLUSIVE_LIMIT,
                    });
                }
            }
            return;
        }

        if let Some(exclusive) = &mut object.exclusive {
            exclusive.depth = exclusive.depth.saturating_sub(1);
            if exclusive.depth == 0 {
                object.exclusive = None;
            }
        }

        if failed {
            object.failure = Some("its exclusive section failed".to_owned());
        }

        self.attention.insert(name.clone());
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
            failure: None,
            used: Instant::now(),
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

    // After a turn: outgoing requests of the turn wait for its commit, and
    // whatever the acknowledged commits held back goes out, in order.
    pub(crate) fn settle_gates(&mut self) {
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
    }

    // Fails everything the gates hold, with `answer` for held responses.
    pub(crate) fn fail_gates(&mut self, reason: &str, answer: impl Fn() -> Answer) {
        for held in self.held.drain(..) {
            let _ = held.reply.send(answer());
        }
        for gated in self.gated.drain(..) {
            let _ = gated.open.send(Err(Reset(reason.to_owned())));
        }
    }
}
