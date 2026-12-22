// What the guest API answers a program about its own sandbox, its broker
// routes, and its children.
use std::num::NonZeroU16;

use capsid_protocol::ExitOutcome;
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

    pub next_offset: u64,

    pub truncated: bool,

    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildCommand {
    Running {
        attempt: AttemptId,
    },

    Exited {
        attempt: AttemptId,

        outcome: ExitOutcome,

        stdout: String,

        stderr: String,

        truncated: bool,
    },
}

impl ChildCommand {
    pub fn attempt(&self) -> AttemptId {
        match self {
            Self::Running { attempt } | Self::Exited { attempt, .. } => *attempt,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CommandStatus {
    pub request_id: RequestId,

    #[serde(flatten)]
    pub command: ChildCommand,
}
