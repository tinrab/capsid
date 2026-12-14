use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_model::{
    Name,
    script::{Limits, LoadedVersion},
};
use capsid_protocol::ContentDigest;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::{
    executor::{clients::Clients, failure::FetchError, objects::Objects},
    invocation::{Answer, Call, HttpResponse, ObjectName},
    meters::Meters,
    storage::{CommitError, Stored},
};

// Lines one invocation keeps, and the length of each.
const MAX_LOG_LINES: usize = 1024;

const MAX_LOG_LINE_BYTES: usize = 16 * 1024;

// Timers one isolate may have pending.
pub(crate) const MAX_TIMERS: usize = 10_000;

#[derive(Debug, Serialize)]
pub(crate) struct LogLine {
    level: String,

    message: String,
}

// What an isolate's ops share with its executor, kept in an isolate slot.
pub(crate) struct State {
    pub(crate) version: ContentDigest,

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

    // The next ID of a promise or an invocation.
    next_id: u32,

    pub(crate) promises: HashMap<u32, v8::Global<v8::PromiseResolver>>,

    pub(crate) invocations: HashMap<u32, Invocation>,

    // What the JavaScript reported during the last turn.
    pub(crate) signals: Vec<Signal>,

    // Alarm handlers that finished, for the executor to settle.
    pub(crate) ended: Vec<EndedAlarm>,

    pub(crate) timers: usize,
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
            signals: Vec::new(),
            ended: Vec::new(),
            timers: 0,
        }
    }

    pub(crate) fn issue_id(&mut self) -> u32 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        id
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

    pub(crate) error: Option<String>,

    pub(crate) logs: Vec<LogLine>,

    pub(crate) truncated: bool,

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
            error: None,
            logs: Vec::new(),
            truncated: false,
            subrequests: 0,
            cpu: Duration::ZERO,
            limits: *limits,
        }
    }

    pub(crate) fn log(&mut self, level: String, mut message: String) {
        if self.logs.len() >= MAX_LOG_LINES {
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

        self.logs.push(LogLine { level, message });
    }

    pub(crate) fn answer(&mut self, answer: Answer) {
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
            last: mark.last,
            ok,
            reply,
        })
    }
}

// The stored time an alarm handler runs for, and whether it is the last try.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AlarmMark {
    pub(crate) at: u64,

    pub(crate) last: bool,

    // How long the handler may run, under the project's ceiling.
    pub(crate) wall: Duration,
}

// An alarm handler that finished, and whether it succeeded.
pub(crate) struct EndedAlarm {
    pub(crate) name: ObjectName,

    pub(crate) at: u64,

    pub(crate) last: bool,

    pub(crate) ok: bool,

    pub(crate) reply: oneshot::Sender<Answer>,
}

pub(crate) enum Signal {
    Respond { id: u32, response: HttpResponse },

    Fail { id: u32, error: String },

    Done { id: u32 },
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
    pub(crate) version: ContentDigest,

    pub(crate) promise: u32,

    pub(crate) invocation: Option<u32>,

    pub(crate) result: Result<Settled, FetchError>,
}

pub(crate) enum Settled {
    Slept,

    Fetched { meta: String, body: Vec<u8> },
}
