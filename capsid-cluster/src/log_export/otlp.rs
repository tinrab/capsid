use capsid_core::units::{SECOND_MS, SECOND_NANOS};
use capsid_model::{
    AttemptId, ProjectId, function::marked, time::UnixMillis, worker::WorkerRecord,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::log_export::Taken;

const MILLI_NANOS: u64 = SECOND_NANOS / SECOND_MS;

// Of the severities that OTLP numbers.
const WARNING: u8 = 13;

// What the logs of an instance are labelled with, and whose sink they go to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Source {
    pub sink: ProjectId,

    pub project: String,

    // Such as `function/embed`.
    pub owner: String,

    pub instance: String,
}

fn attribute(key: &str, value: impl ToString) -> Value {
    json!({"key": key, "value": {"stringValue": value.to_string()}})
}

// Log records for one request.
pub(crate) struct Batch {
    // When the worker read them; programs don't say when they wrote a line.
    time: String,

    resources: Vec<Value>,

    bytes: usize,
}

impl Batch {
    pub(crate) fn new(now: UnixMillis) -> Self {
        Self {
            time: (u128::from(now.as_ms()) * u128::from(MILLI_NANOS)).to_string(),
            resources: Vec::new(),
            bytes: 0,
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn add(
        &mut self,
        attempt: AttemptId,
        record: &WorkerRecord,
        source: &Source,
        taken: &Taken,
    ) {
        self.bytes += taken.text.len();
        let mut records = Vec::new();
        if taken.lost > 0 {
            records.push(json!({
                "timeUnixNano": self.time,
                "observedTimeUnixNano": self.time,
                "severityNumber": WARNING,
                "severityText": "WARN",
                "body": {"stringValue": format!(
                    "capsid: {} bytes of output were lost before this line", taken.lost
                )},
            }));
        }

        let function = source.owner.starts_with("function/");
        for line in taken.text.split(|byte| *byte == b'\n') {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.is_empty() {
                continue;
            }

            let (call, line) = match marked(line) {
                Some((call, line)) if function => (Some(call), line),
                _ => (None, line),
            };
            let attributes: Vec<Value> = call
                .into_iter()
                .map(|call| attribute("capsid.call", call))
                .collect();
            records.push(json!({
                "timeUnixNano": self.time,
                "observedTimeUnixNano": self.time,
                "body": {"stringValue": String::from_utf8_lossy(line)},
                "attributes": attributes,
            }));
        }

        let service = source
            .owner
            .split_once('/')
            .map_or(source.owner.as_str(), |(_, name)| name);
        self.resources.push(json!({
            "resource": {"attributes": [
                attribute("service.name", service),
                attribute("service.instance.id", record.instance),
                attribute("capsid.project", &source.project),
                attribute("capsid.owner", &source.owner),
                attribute("capsid.instance", &source.instance),
                attribute("capsid.attempt", attempt),
            ]},
            "scopeLogs": [{"scope": {"name": "capsid"}, "logRecords": records}],
        }));
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        json!({"resourceLogs": self.resources})
            .to_string()
            .into_bytes()
    }
}
