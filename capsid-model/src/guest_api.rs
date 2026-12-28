// What the guest API answers a program about its own sandbox, its broker
// routes, and its children.
use std::num::NonZeroU16;

use capsid_protocol::{ExitOutcome, session};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, ChildBudget, EgressPolicy, InstanceId, NodeId, RequestId, Resources,
    egress::{Allowance, Usage},
    job::State,
    ledger::Access,
    workload::Inspection,
};

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "GuestIdentity"))]
pub struct Identity {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub name: String,

    pub workload: Option<String>,

    pub replica: Option<String>,

    pub ordinal: Option<u16>,

    pub node: NodeId,

    pub resources: Resources,

    pub egress: EgressPolicy,

    pub ledgers: Vec<BoundLedger>,

    pub children: Option<ChildBudget>,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BoundLedger {
    pub name: String,

    pub access: Access,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "BrokerUpstream"))]
#[serde(deny_unknown_fields)]
pub struct Upstream {
    pub host: String,

    pub port: NonZeroU16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Broker {
    pub name: String,

    pub url: String,

    pub upstream: Upstream,

    pub methods: Vec<String>,

    pub paths: Vec<String>,

    pub usage: Usage,

    pub remaining: Allowance,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "ChildInspection"))]
pub struct Child {
    pub name: String,

    #[serde(flatten)]
    pub inspection: Inspection,
}

impl Child {
    pub fn finished(&self) -> bool {
        self.inspection
            .job
            .as_ref()
            .is_some_and(|run| matches!(run.state, State::Finished { .. }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ChildLogs {
    pub attempt: AttemptId,

    pub offset: u64,

    pub next: u64,

    pub truncated: bool,

    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildCommand {
    pub attempt: AttemptId,

    pub output: session::Output,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CommandStatus {
    pub request_id: RequestId,

    pub attempt: AttemptId,

    // Past the offset asked for when the child no longer keeps what lies
    // between.
    pub offset: u64,

    pub next: u64,

    pub stdout: String,

    pub stderr: String,

    pub timed_out: bool,

    // None while the command runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<ExitOutcome>,
}

impl CommandStatus {
    pub fn new(request_id: RequestId, command: ChildCommand) -> Self {
        let ChildCommand { attempt, output } = command;
        Self {
            request_id,
            attempt,
            offset: output.offset,
            next: output.next,
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            timed_out: output.timed_out,
            exit: output.exit,
        }
    }
}
