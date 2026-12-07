use std::io::{self, Write};

use capsid_model::{script::LoadedVersion, time::UnixMillis};
use capsid_protocol::ContentDigest;
use serde::Serialize;

use crate::{
    executor::{Breach, Invocation, LoadError, LogLine},
    meters::Meters,
};

pub(crate) struct HttpRequest {
    pub(crate) method: String,

    pub(crate) url: String,

    pub(crate) headers: Vec<(String, String)>,

    pub(crate) body: Vec<u8>,
}

pub(crate) struct HttpResponse {
    pub(crate) status: u16,

    pub(crate) headers: Vec<(String, String)>,

    pub(crate) body: Vec<u8>,
}

pub(crate) enum Event {
    Fetch(HttpRequest),

    Scheduled { cron: String, slot: UnixMillis },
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

impl Event {
    // The event's kind, its fields as JSON, and its body, as the runtime
    // layer takes them.
    pub(crate) fn encode(self) -> (&'static str, String, Option<Vec<u8>>) {
        match self {
            Self::Fetch(request) => {
                let meta = serde_json::to_string(&FetchMeta {
                    method: &request.method,
                    url: &request.url,
                    headers: &request.headers,
                })
                .unwrap_or_default();
                ("fetch", meta, Some(request.body))
            }
            Self::Scheduled { cron, slot } => {
                let meta = serde_json::to_string(&ScheduledMeta {
                    cron: &cron,
                    scheduled_time: slot.as_ms(),
                })
                .unwrap_or_default();
                ("scheduled", meta, None)
            }
        }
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
}

// How an invocation ended, as its record names it.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Ok,

    Exception,

    ExceededCpu,

    ExceededMemory,

    Timeout,

    LoadFailed,

    // A budget on a script meter was used up, so the host refused it.
    Budget,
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

    outcome: Outcome,

    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<u16>,

    cpu_ms: u64,

    wall_ms: u64,

    subrequests: u32,

    #[serde(skip_serializing_if = "<[LogLine]>::is_empty")]
    logs: &'a [LogLine],

    #[serde(skip_serializing_if = "std::ops::Not::not")]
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
            outcome,
            status: invocation.status,
            cpu_ms: u64::try_from(invocation.cpu.as_millis()).unwrap_or(u64::MAX),
            wall_ms: u64::try_from(invocation.started.elapsed().as_millis()).unwrap_or(u64::MAX),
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

    // A request the host refused because a budget on a script meter was
    // used up.
    pub(crate) fn refused(script: &'a str, version: &'a ContentDigest, reason: &'a str) -> Self {
        Self {
            finished_at: UnixMillis::now(),
            script,
            version,
            event: "fetch",
            outcome: Outcome::Budget,
            status: Some(429),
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
        if let Ok(line) = serde_json::to_string(self) {
            let mut stdout = io::stdout().lock();
            let _ = writeln!(stdout, "{line}");
            let _ = stdout.flush();
        }
    }
}
