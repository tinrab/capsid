use std::{
    io::{self, Write},
    time::Duration,
};

use capsid_core::{ErrorReport as _, diagnostic, is_default, millis, named_enum};
use capsid_model::{
    durable::Limits, event, kind::CustomObject, script::LoadedVersion, time::UnixMillis,
};
use capsid_protocol::{ContentDigest, DurableClassId};
use hyper::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::{
    body::Body,
    executor::{Breach, Invocation, LoadError, LogLine},
    meters::Meters,
    sockets::Described,
};

pub(crate) const FETCH: &str = "fetch";

pub(crate) const DURABLE_FETCH: &str = "durable-fetch";

const DURABLE_ALARM: &str = "durable-alarm";

const DURABLE_SOCKET: &str = "durable-socket";

// Nobody waits for the answer of a running request any more.
const LEFT: &str = "left";

const ABORT_ERROR: &str = "AbortError";

pub(crate) struct HttpRequest {
    pub(crate) method: String,

    pub(crate) url: String,

    pub(crate) headers: Vec<(String, String)>,

    pub(crate) body: Body,
}

pub(crate) struct HttpResponse {
    pub(crate) status: u16,

    pub(crate) headers: Vec<(String, String)>,

    pub(crate) body: Body,
}

pub(crate) enum Event {
    Fetch(HttpRequest),

    Scheduled { cron: String, slot: UnixMillis },

    // One of the project's events, of a kind the script declares.
    Delivered(Box<event::Event>),

    // An object of a kind the script reconciles, as it is now.
    Reconcile(Box<CustomObject>),
}

// What an object is asked to do: answer a request, run its alarm, take an
// event of one of its sockets, or delete its storage.
pub(crate) enum ObjectEvent {
    Fetch(HttpRequest),

    Alarm(AlarmRun),

    // An event of socket `id`; a closed socket's last event names it as it
    // was, since the host no longer holds it.
    Socket {
        id: u64,

        closed: Option<Described>,

        event: SocketEvent,
    },

    Delete,
}

impl ObjectEvent {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Fetch(_) => DURABLE_FETCH,
            Self::Alarm(_) => DURABLE_ALARM,
            Self::Socket { .. } => DURABLE_SOCKET,
            Self::Delete => "durable-delete",
        }
    }
}

// A run of an object's alarm: how many runs failed before, and whether it
// is the last try.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AlarmRun {
    pub(crate) retry: u32,

    pub(crate) last: bool,
}

pub(crate) enum SocketEvent {
    Message(Message),

    Close {
        code: u16,

        reason: String,

        clean: bool,
    },

    Error(String),
}

pub(crate) enum Message {
    Text(String),

    Binary(Vec<u8>),
}

// An event as it reaches the runtime layer, with what the executor read for
// it.
pub(crate) enum Dispatch {
    Fetch(HttpRequest),

    Alarm {
        scheduled: UnixMillis,

        retry: u32,
    },

    Socket {
        socket: Described,

        event: SocketEvent,
    },
}

// The object a durable request goes to, with what its class and shard say
// about it.
#[derive(Debug, Clone)]
pub(crate) struct Address {
    pub(crate) class: DurableClassId,

    pub(crate) name: ObjectName,

    // The class the script exports.
    pub(crate) export: String,

    pub(crate) shard: u16,

    pub(crate) generation: u64,

    pub(crate) storage_mib: u32,

    pub(crate) idle: Duration,

    // The project's ceilings on one object.
    pub(crate) limits: Limits,
}

impl Address {
    pub(crate) fn alarm_wall(&self) -> Duration {
        Duration::from_millis(self.limits.alarm_ms)
    }
}

// An object on this host: the name of its class and its key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ObjectName {
    pub(crate) class: String,

    pub(crate) key: String,
}

impl ObjectName {
    pub(crate) fn describe(&self) -> String {
        format!("durable {}/{}", self.class, self.key)
    }
}

// A request one object sends another through a binding in `env`.
pub(crate) struct Call {
    pub(crate) class: String,

    pub(crate) key: String,

    pub(crate) request: HttpRequest,

    pub(crate) reply: oneshot::Sender<Result<HttpResponse, Failure>>,
}

// Why a request got no response from a script, as its client reads it.
pub(crate) type Failure = (StatusCode, String);

pub(crate) fn failure(status: StatusCode, message: impl Into<String>) -> Failure {
    (status, message.into())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FetchMeta<'a> {
    method: &'a str,

    url: &'a str,

    headers: &'a [(String, String)],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScheduledMeta<'a> {
    cron: &'a str,

    scheduled_time: u64,
}

// An event as the runtime layer takes it: its kind, its fields as JSON, and
// its body.
pub(crate) struct Encoded {
    pub(crate) kind: &'static str,

    pub(crate) meta: String,

    pub(crate) body: Option<Body>,
}

impl Encoded {
    fn of(
        kind: &'static str,
        fields: &impl Serialize,
        body: Option<Body>,
    ) -> serde_json::Result<Self> {
        Ok(Self {
            kind,
            meta: serde_json::to_string(fields)?,
            body,
        })
    }
}

impl Event {
    pub(crate) fn encode(self) -> serde_json::Result<Encoded> {
        match self {
            Self::Fetch(HttpRequest {
                method,
                url,
                headers,
                body,
            }) => {
                let meta = FetchMeta {
                    method: &method,
                    url: &url,
                    headers: &headers,
                };
                Encoded::of(FETCH, &meta, Some(body))
            }
            Self::Scheduled { cron, slot } => {
                let meta = ScheduledMeta {
                    cron: &cron,
                    scheduled_time: slot.as_ms(),
                };
                Encoded::of("scheduled", &meta, None)
            }
            Self::Delivered(event) => Encoded::of("event", &event, None),
            Self::Reconcile(object) => Encoded::of("reconcile", &object, None),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DurableMeta<'a> {
    method: &'a str,

    url: &'a str,

    headers: &'a [(String, String)],

    class: &'a str,

    key: &'a str,

    export: &'a str,

    // Rises each time the object opens or changes version, so the runtime
    // builds a new instance instead of reusing one from before.
    incarnation: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EvictMeta<'a> {
    class: &'a str,

    key: &'a str,

    incarnation: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AlarmMeta<'a> {
    class: &'a str,

    key: &'a str,

    export: &'a str,

    incarnation: u64,

    scheduled_time: u64,

    retry_count: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SocketMeta<'a> {
    class: &'a str,

    key: &'a str,

    export: &'a str,

    incarnation: u64,

    socket: &'a Described,

    // `message`, `close`, or `error`.
    event: &'static str,

    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<&'a str>,

    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<u16>,

    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,

    #[serde(skip_serializing_if = "Option::is_none")]
    was_clean: Option<bool>,

    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
}

pub(crate) fn durable_event(
    address: &Address,
    dispatch: Dispatch,
    incarnation: u64,
) -> serde_json::Result<Encoded> {
    let (class, key, export) = (&address.name.class, &address.name.key, &address.export);
    match dispatch {
        Dispatch::Fetch(HttpRequest {
            method,
            url,
            headers,
            body,
        }) => {
            let meta = DurableMeta {
                method: &method,
                url: &url,
                headers: &headers,
                class,
                key,
                export,
                incarnation,
            };
            Encoded::of(DURABLE_FETCH, &meta, Some(body))
        }
        Dispatch::Alarm { scheduled, retry } => {
            let meta = AlarmMeta {
                class,
                key,
                export,
                incarnation,
                scheduled_time: scheduled.as_ms(),
                retry_count: retry,
            };
            Encoded::of(DURABLE_ALARM, &meta, None)
        }
        Dispatch::Socket { socket, event } => {
            let mut meta = SocketMeta {
                class,
                key,
                export,
                incarnation,
                socket: &socket,
                event: "message",
                text: None,
                code: None,
                reason: None,
                was_clean: None,
                error: None,
            };
            let body = match &event {
                SocketEvent::Message(Message::Text(text)) => {
                    meta.text = Some(text);
                    None
                }
                SocketEvent::Message(Message::Binary(data)) => Some(data.clone().into()),
                SocketEvent::Close {
                    code,
                    reason,
                    clean,
                } => {
                    meta.event = "close";
                    meta.code = Some(*code);
                    meta.reason = Some(reason);
                    meta.was_clean = Some(*clean);
                    None
                }
                SocketEvent::Error(error) => {
                    meta.event = "error";
                    meta.error = Some(error);
                    None
                }
            };
            Encoded::of(DURABLE_SOCKET, &meta, body)
        }
    }
}

// The event that drops an object's instance of `incarnation` from the
// runtime layer.
pub(crate) fn evict_event(name: &ObjectName, incarnation: u64) -> serde_json::Result<Encoded> {
    let meta = EvictMeta {
        class: &name.class,
        key: &name.key,
        incarnation,
    };
    Encoded::of("durable-evict", &meta, None)
}

// Why nobody waits for a request's answer any more, as the name and the
// message of the DOMException that its signal aborts with.
#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct Leaving {
    name: &'static str,

    pub(crate) message: &'static str,
}

impl Leaving {
    pub(crate) const CLIENT: Self = Self {
        name: ABORT_ERROR,
        message: "the client left",
    };

    pub(crate) const TIMED_OUT: Self = Self {
        name: "TimeoutError",
        message: "the response took longer than wall_ms",
    };

    pub(crate) const MOVED: Self = Self {
        name: ABORT_ERROR,
        message: "the durable moved to another version or host, or was deleted",
    };

    pub(crate) fn encode(self) -> serde_json::Result<Encoded> {
        Encoded::of(LEFT, &self, None)
    }
}

// How an invocation ended, for whoever waits on it.
pub(crate) enum Answer {
    Response(HttpResponse),

    // The handler finished without a response, as a scheduled one does.
    Completed,

    // The handler threw; its record holds the exception.
    Failed,

    // The version could not be loaded.
    Unloadable(LoadError),

    Exceeded(Breach),

    TimedOut,

    // The object broke while the request ran or waited; the next request
    // starts it again from its last acknowledged commit.
    Reset(String),

    // The object's commit would have grown it while its project's durables
    // are over their quota; it starts again from its last acknowledged
    // commit.
    Full(String),

    // The object could not take the request.
    Unavailable(String),
}

impl Answer {
    // The response a client of `name` receives for how its invocation ended.
    pub(crate) fn into_reply(self, name: &str) -> Result<HttpResponse, Failure> {
        match self {
            Self::Response(response) => Ok(response),
            Self::TimedOut => Err(failure(
                StatusCode::GATEWAY_TIMEOUT,
                format!("{name} did not respond in time"),
            )),
            Self::Completed => Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{name} finished without a response"),
            )),
            // The exception is in the script's logs; a client sees only that
            // it failed, as from any server.
            Self::Failed => Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{name} failed; see `capsid script logs`"),
            )),
            Self::Unloadable(error) => Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{name} could not be loaded: {}", error.report()),
            )),
            Self::Exceeded(breach) => {
                Err(failure(StatusCode::SERVICE_UNAVAILABLE, breach.describe()))
            }
            Self::Reset(reason) => Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the durable was reset: {reason}"),
            )),
            Self::Full(reason) => Err(failure(StatusCode::INSUFFICIENT_STORAGE, reason)),
            Self::Unavailable(reason) => Err(failure(StatusCode::SERVICE_UNAVAILABLE, reason)),
        }
    }
}

named_enum! {
    // How an invocation ended, as its record names it.
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    pub(crate) enum Outcome {
        Ok = "ok",
        Exception = "exception",
        ExceededCpu = "exceeded_cpu",
        ExceededMemory = "exceeded_memory",
        Timeout = "timeout",
        // The client left before it had the whole answer.
        Cancelled = "cancelled",
        LoadFailed = "load_failed",
        // A budget on a script meter was used up, so the host refused it.
        Budget = "budget",
        // The object it ran on broke.
        Reset = "reset",
    }
}

impl From<Breach> for Outcome {
    fn from(breach: Breach) -> Self {
        match breach {
            Breach::Cpu => Self::ExceededCpu,
            Breach::Memory => Self::ExceededMemory,
        }
    }
}

// One line of a script host's output per invocation, which `capsid script
// logs` reads.
#[derive(Serialize)]
pub(crate) struct Record<'a> {
    finished_at: UnixMillis,

    script: &'a str,

    version: &'a ContentDigest,

    event: &'a str,

    // The durable whose event it was, as `CLASS/KEY`.
    #[serde(skip_serializing_if = "Option::is_none")]
    durable: Option<String>,

    outcome: Outcome,

    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<u16>,

    cpu_ms: u64,

    wall_ms: u64,

    subrequests: u32,

    #[serde(skip_serializing_if = "<[LogLine]>::is_empty")]
    logs: &'a [LogLine],

    #[serde(skip_serializing_if = "is_default")]
    truncated: bool,

    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
}

impl<'a> Record<'a> {
    pub(crate) fn finished(
        script: &'a str,
        version: &'a ContentDigest,
        invocation: &'a Invocation,
        outcome: Outcome,
    ) -> Self {
        Self {
            finished_at: UnixMillis::now(),
            script,
            version,
            event: invocation.event,
            durable: invocation
                .object
                .as_ref()
                .map(|name| format!("{}/{}", name.class, name.key)),
            outcome,
            status: invocation.status,
            cpu_ms: millis(invocation.cpu),
            wall_ms: millis(invocation.started.elapsed()),
            subrequests: invocation.subrequests,
            logs: &invocation.logs,
            truncated: invocation.truncated,
            error: invocation.error.as_deref(),
        }
    }

    // An invocation whose version could not be loaded.
    pub(crate) fn failed(version: &'a LoadedVersion, event: &'a str, error: &'a str) -> Self {
        Self {
            finished_at: UnixMillis::now(),
            script: version.script.as_str(),
            version: &version.id,
            event,
            durable: None,
            outcome: Outcome::LoadFailed,
            status: None,
            cpu_ms: 0,
            wall_ms: 0,
            subrequests: 0,
            logs: &[],
            truncated: false,
            error: Some(error),
        }
    }

    // An event of kind `event` that the host refused because a budget on a
    // script meter was used up.
    pub(crate) fn refused(
        script: &'a str,
        version: &'a ContentDigest,
        event: &'a str,
        reason: &'a str,
        durable: Option<String>,
    ) -> Self {
        Self {
            finished_at: UnixMillis::now(),
            script,
            version,
            event,
            durable,
            outcome: Outcome::Budget,
            status: matches!(event, FETCH | DURABLE_FETCH)
                .then_some(StatusCode::TOO_MANY_REQUESTS.as_u16()),
            cpu_ms: 0,
            wall_ms: 0,
            subrequests: 0,
            logs: &[],
            truncated: false,
            error: Some(reason),
        }
    }

    // Counts an invocation that ran into the script's meters, then prints it.
    pub(crate) fn emit(&self, meters: &Meters) {
        meters.count(self.script, self.cpu_ms);
        self.print();
    }

    pub(crate) fn print(&self) {
        let line = match serde_json::to_string(self) {
            Ok(line) => line,
            Err(error) => {
                diagnostic::warning!(
                    "capsid-isolate: an invocation of {} could not be recorded: {}",
                    self.script,
                    error.report()
                );
                return;
            }
        };
        let mut stdout = io::stdout().lock();
        let _ = writeln!(stdout, "{line}");
        let _ = stdout.flush();
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_refused_event_is_recorded_as_its_kind() -> Result {
        let version = ContentDigest::of(b"version");
        for (event, status) in [
            (DURABLE_FETCH, serde_json::json!(429)),
            (DURABLE_ALARM, serde_json::Value::Null),
        ] {
            let record = Record::refused("hello", &version, event, "over budget", None);
            let record = serde_json::to_value(&record)?;
            assert_eq!(record["event"], event);
            assert_eq!(record["status"], status);
        }
        Ok(())
    }
}
