use std::{
    collections::{BTreeMap, HashMap},
    mem,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::units::{KIB, bytes_usize};
use capsid_model::{
    Name,
    script::{Limits, LoadedVersion},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use hyper::body::Bytes;
use serde::Serialize;
use tokio::{
    sync::{mpsc, oneshot},
    task::AbortHandle,
};

use crate::{
    body::Body,
    executor::{
        body_ops::{Outlet, Source},
        clients::Clients,
        failure::{FetchError, SubrequestLimit},
        objects::Objects,
    },
    invocation::{Answer, Call, DURABLE_FETCH, FETCH, HttpResponse, ObjectName, Outcome, Record},
    meters::Meters,
    storage::{CommitError, Stored},
};

// Lines one invocation keeps, and the length of each.
const MAX_LOG_LINES: usize = 1024;

const MAX_LOG_LINE_BYTES: usize = bytes_usize(16 * KIB);

// Timers one isolate may have pending.
pub(crate) const MAX_TIMERS: usize = 10_000;

#[derive(Debug, Serialize)]
pub(crate) struct LogLine {
    level: String,

    message: String,
}

#[derive(Debug, Default)]
pub(crate) struct Log {
    pub(crate) lines: Vec<LogLine>,

    // Whether lines or parts of them are missing.
    pub(crate) truncated: bool,
}

impl Log {
    fn add(&mut self, level: String, mut message: String) {
        if self.lines.len() >= MAX_LOG_LINES {
            self.truncated = true;
            return;
        }

        if message.len() > MAX_LOG_LINE_BYTES {
            let mut end = MAX_LOG_LINE_BYTES;
            while !message.is_char_boundary(end) {
                end -= 1;
            }

            message.truncate(end);
            self.truncated = true;
        }

        self.lines.push(LogLine { level, message });
    }
}

// A promise that was rejected while nothing handled it, and the invocation
// whose code ran.
struct Rejection {
    promise: v8::Global<v8::Promise>,

    reason: v8::Global<v8::Value>,

    invocation: Option<u32>,
}

// What an isolate's ops share with its executor, kept in an isolate slot.
pub(crate) struct State {
    pub(crate) version: ContentDigest,

    pub(crate) build: ContentDigest,

    pub(crate) script: String,

    // The buckets the version binds in `env`, by binding.
    pub(crate) buckets: BTreeMap<String, Name>,

    // The limits the isolate was created with; work no invocation waits on
    // gets their CPU budget.
    pub(crate) limits: Limits,

    pub(crate) wakes: mpsc::UnboundedSender<Wake>,

    pub(crate) clients: Clients,

    pub(crate) meters: Arc<Meters>,

    // The objects of every isolate on this executor; an object's instance
    // lives in the isolate of the version it runs.
    pub(crate) objects: Arc<Mutex<Objects>>,

    // Where calls to objects through `env` bindings go.
    pub(crate) calls: mpsc::UnboundedSender<Call>,

    // The next ID of a promise, an invocation, a source, or an outlet.
    next_id: u32,

    pub(crate) promises: HashMap<u32, v8::Global<v8::PromiseResolver>>,

    pub(crate) invocations: HashMap<u32, Invocation>,

    // The requests and bodies the host reads for the running invocations,
    // and the bodies they write.
    pub(crate) sources: HashMap<u32, Source>,

    pub(crate) outlets: HashMap<u32, Outlet>,

    // What the JavaScript reported during the last turn.
    pub(crate) signals: Vec<Signal>,

    // Alarm handlers that finished, for the executor to settle.
    pub(crate) ended: Vec<EndedAlarm>,

    // The timers that wait, by the number the runtime layer gave each.
    pub(crate) timers: HashMap<u32, Sleeping>,

    // What the script logged while no invocation ran, as its modules were
    // evaluated or after the invocation had ended.
    outside: Log,

    // The rejections of this turn that nothing handled so far.
    rejections: Vec<Rejection>,
}

pub(crate) struct Sleeping {
    pub(crate) promise: u32,

    pub(crate) task: AbortHandle,
}

impl State {
    pub(crate) fn new(version: &LoadedVersion, links: Links) -> Self {
        let Links {
            wakes,
            clients,
            meters,
            objects,
            calls,
        } = links;
        Self {
            version: version.id.clone(),
            build: version.build.clone(),
            script: version.script.to_string(),
            buckets: version.buckets.clone(),
            limits: version.limits,
            wakes,
            clients,
            meters,
            objects,
            calls,
            next_id: 0,
            promises: HashMap::new(),
            invocations: HashMap::new(),
            sources: HashMap::new(),
            outlets: HashMap::new(),
            signals: Vec::new(),
            ended: Vec::new(),
            timers: HashMap::new(),
            outside: Log::default(),
            rejections: Vec::new(),
        }
    }

    pub(crate) fn log(&mut self, invocation: Option<u32>, level: String, message: String) {
        invocation
            .and_then(|id| self.invocations.get_mut(&id))
            .map_or(&mut self.outside, |invocation| &mut invocation.log)
            .add(level, message);
    }

    // Prints what the script logged outside invocations.
    pub(crate) fn print_outside(&mut self) {
        let log = mem::take(&mut self.outside);
        if !log.lines.is_empty() {
            Record::outside(&self.script, &self.version, &log).print();
        }
    }

    pub(crate) fn rejected(
        &mut self,
        promise: v8::Global<v8::Promise>,
        reason: v8::Global<v8::Value>,
        invocation: Option<u32>,
    ) {
        if self.rejections.len() < MAX_LOG_LINES {
            self.rejections.push(Rejection {
                promise,
                reason,
                invocation,
            });
        }
    }

    pub(crate) fn handled(&mut self, promise: &v8::Global<v8::Promise>) {
        self.rejections
            .retain(|rejection| rejection.promise != *promise);
    }

    // The reasons of the rejections that nothing handled in this turn, with
    // the invocation of each.
    pub(crate) fn unhandled(&mut self) -> Vec<(v8::Global<v8::Value>, Option<u32>)> {
        mem::take(&mut self.rejections)
            .into_iter()
            .map(|rejection| (rejection.reason, rejection.invocation))
            .collect()
    }

    pub(crate) fn issue_id(&mut self) -> u32 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        id
    }

    // Removes invocation `id` with what it still reads and writes.
    pub(crate) fn end(&mut self, id: u32) -> Option<Invocation> {
        let invocation = self.invocations.remove(&id)?;
        self.release_bodies(id);
        Some(invocation)
    }

    // Counts a subrequest of `invocation` before it leaves, so a script past
    // its limit sends nothing.
    pub(crate) fn count_subrequest(
        &mut self,
        invocation: Option<u32>,
    ) -> Result<(), SubrequestLimit> {
        let Some(invocation) = invocation.and_then(|id| self.invocations.get_mut(&id)) else {
            return Ok(());
        };
        if invocation.subrequests >= invocation.limits.subrequests {
            return Err(SubrequestLimit);
        }

        invocation.subrequests += 1;
        Ok(())
    }

    // Breaks off the answers that the invocations of object `name` still
    // write, and returns those invocations.
    pub(crate) fn break_answers(&mut self, name: &ObjectName, reason: &str) -> Vec<u32> {
        let Self {
            invocations,
            outlets,
            ..
        } = self;
        invocations
            .iter_mut()
            .filter(|(_, invocation)| invocation.object.as_ref() == Some(name))
            .filter_map(|(id, invocation)| {
                outlets.remove(&invocation.answer?);
                invocation.error = Some(reason.to_owned());
                invocation.leave(Outcome::Cancelled);
                Some(*id)
            })
            .collect()
    }

    // The invocations whose client left since this was last asked: each is
    // cut short, as `Cancelled`, or as `Timeout` when the client waited for
    // the whole of `wall_ms`.
    pub(crate) fn abandoned(&mut self, now: Instant) -> Vec<(u32, Outcome)> {
        let Self {
            invocations,
            outlets,
            ..
        } = self;
        invocations
            .iter_mut()
            .filter(|(_, invocation)| invocation.cut.is_none() && invocation.left(outlets))
            .map(|(id, invocation)| {
                let waited = invocation.started + Duration::from_millis(invocation.limits.wall_ms);
                let outcome = if invocation.status.is_none() && waited <= now {
                    Outcome::Timeout
                } else {
                    Outcome::Cancelled
                };
                invocation.leave(outcome);
                (*id, outcome)
            })
            .collect()
    }
}

// What every isolate of one executor gets.
pub(crate) struct Links {
    pub(crate) wakes: mpsc::UnboundedSender<Wake>,

    pub(crate) clients: Clients,

    pub(crate) meters: Arc<Meters>,

    pub(crate) objects: Arc<Mutex<Objects>>,

    pub(crate) calls: mpsc::UnboundedSender<Call>,
}

pub(crate) struct Invocation {
    pub(crate) event: &'static str,

    // The object a durable request runs on; its storage and gates are that
    // object's.
    pub(crate) object: Option<ObjectName>,

    // The alarm it runs, when it is an alarm handler.
    pub(crate) alarm: Option<AlarmMark>,

    pub(crate) started: Instant,

    // When the invocation and its `waitUntil` work are abandoned.
    pub(crate) deadline: Instant,

    pub(crate) reply: Option<oneshot::Sender<Answer>>,

    pub(crate) status: Option<u16>,

    // The outlet of the answer's body, while the script writes it.
    pub(crate) answer: Option<u32>,

    // Why its client won't have a whole answer, which its record then says
    // whatever the handler does about it.
    pub(crate) cut: Option<Outcome>,

    pub(crate) error: Option<String>,

    pub(crate) log: Log,

    pub(crate) subrequests: u32,

    pub(crate) cpu: Duration,

    // The version's limits when the invocation started, which a lowered
    // ceiling may have cut since the isolate was created.
    pub(crate) limits: Limits,
}

impl Invocation {
    pub(crate) fn new(
        event: &'static str,
        limits: &Limits,
        reply: oneshot::Sender<Answer>,
    ) -> Self {
        let started = Instant::now();
        Self {
            event,
            object: None,
            alarm: None,
            started,
            deadline: started
                + Duration::from_millis(limits.wall_ms.saturating_add(limits.wait_until_ms)),
            reply: Some(reply),
            status: None,
            answer: None,
            cut: None,
            error: None,
            log: Log::default(),
            subrequests: 0,
            cpu: Duration::ZERO,
            limits: *limits,
        }
    }

    // What is left is `waitUntil` work, for which the time starts now.
    pub(crate) fn answered(&mut self) {
        self.answer = None;
        self.deadline = Instant::now() + Duration::from_millis(self.limits.wait_until_ms);
    }

    // Whether the client of a request went before it had the answer.
    fn left(&self, outlets: &HashMap<u32, Outlet>) -> bool {
        match (&self.reply, self.answer) {
            (Some(reply), _) => matches!(self.event, FETCH | DURABLE_FETCH) && reply.is_closed(),
            (None, Some(number)) => outlets.get(&number).is_some_and(Outlet::left),
            (None, None) => false,
        }
    }

    pub(crate) fn leave(&mut self, outcome: Outcome) {
        self.cut.get_or_insert(outcome);
        if self.answer.is_some() {
            self.answered();
        }
    }

    pub(crate) fn reply(&mut self, answer: Answer) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(answer);
        }
    }

    // The end of an alarm handler, taking its reply, which the executor
    // gives once the alarm is settled.
    pub(crate) fn ended_alarm(&mut self, ok: bool) -> Option<EndedAlarm> {
        let mark = self.alarm?;
        let name = self.object.clone()?;
        let reply = self.reply.take()?;
        Some(EndedAlarm {
            name,
            at: mark.at,
            ok,
            reply,
        })
    }
}

// The stored time an alarm handler runs for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AlarmMark {
    pub(crate) at: UnixMillis,

    // How long the handler may run, under the project's ceiling.
    pub(crate) wall: Duration,
}

// An alarm handler that finished, and whether it succeeded.
pub(crate) struct EndedAlarm {
    pub(crate) name: ObjectName,

    pub(crate) at: UnixMillis,

    pub(crate) ok: bool,

    pub(crate) reply: oneshot::Sender<Answer>,
}

pub(crate) enum Signal {
    Respond {
        id: u32,

        response: HttpResponse,

        // Where the script writes the response's body, when it streams it.
        outlet: Option<u32>,
    },

    Fail {
        id: u32,

        error: String,
    },

    Done {
        id: u32,
    },
}

// What wakes an executor besides a new job.
pub(crate) enum Wake {
    Settled(Completion),

    // The worker answered commit `sequence` of an object.
    Acknowledged {
        name: ObjectName,

        sequence: u64,

        result: Result<u64, CommitError>,
    },

    // The worker sent an object's database, or said it has none.
    Loaded {
        name: ObjectName,

        result: Result<Option<Stored>, CommitError>,
    },
}

// An async op that finished on the executor's event loop.
pub(crate) struct Completion {
    pub(crate) build: ContentDigest,

    pub(crate) promise: u32,

    pub(crate) invocation: Option<u32>,

    pub(crate) result: Result<Settled, FetchError>,
}

pub(crate) enum Settled {
    Slept {
        timer: u32,
    },

    // The head of the response to request `number`, and its body.
    Fetched {
        number: u32,

        meta: String,

        body: Body,
    },

    // The next piece of source `number`, or its end.
    Read {
        number: u32,

        data: Option<Bytes>,
    },

    Written,

    // The body of outlet `number` ended.
    Closed {
        number: u32,
    },
}
