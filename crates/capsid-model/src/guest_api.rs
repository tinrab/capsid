// What the guest API answers a program about its own sandbox and its children.

use std::net::Ipv4Addr;

use capsid_core::is_default;
use capsid_protocol::{ExitOutcome, session};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, ChildBudget, EgressPolicy, InstanceId, NodeId, RequestId, Resources,
    cluster::Labels, job::State, ledger::Access, workload::Inspection,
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

    // Where the callers of the service that it provides reach it alone.
    pub address: Option<Ipv4Addr>,

    pub node: NodeId,

    // The labels of the node that programs may see.
    pub labels: Labels,

    pub resources: Resources,

    pub egress: EgressPolicy,

    pub ledgers: Vec<BoundLedger>,

    pub volumes: Vec<MountedVolume>,

    pub children: Option<ChildBudget>,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BoundLedger {
    pub name: String,

    pub access: Access,

    // The reader whose position `PUT /v1/ledgers/NAME/reader` takes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reader: Option<String>,

    // `POST /v1/self/shards` says which of its shards the replica should have.
    #[serde(skip_serializing_if = "is_default")]
    pub assign: bool,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MountedVolume {
    pub path: String,

    pub read_only: bool,

    // How many volumes it took the place of, whose data is gone.
    pub replaced: u32,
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
