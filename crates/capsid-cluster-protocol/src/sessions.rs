use std::num::NonZeroU64;

use capsid_core::{is_default, named_enum};
use capsid_model::{
    AgentTag, AttemptId, NodeId,
    cluster::{Endpoint, Marks, Role, WorkerSession},
    failure::Loss,
    time::{BootId, UnixMillis},
    versions,
};
use capsid_placement::node::{Capability, Report};
use serde::{Deserialize, Serialize};

pub const LIVE_MS: u64 = 10_000;

// A worker that has been silent for longer missed a heartbeat.
pub const FRESH_MS: u64 = 3_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Connect {
    pub protocol: u32,

    pub agent: AgentTag,

    pub boot_id: BootId,

    pub last_controller_epoch: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Connected {
    pub protocol: u32,

    pub session: WorkerSession,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Heartbeat {
    pub protocol: u32,

    pub session: WorkerSession,

    pub sequence: NonZeroU64,

    pub report: Report,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Disconnect {
    pub protocol: u32,

    pub session: WorkerSession,

    pub sequence: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    pub protocol: u32,

    pub session: WorkerSession,

    pub sequence: NonZeroU64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controllers: Vec<Endpoint>,

    // The attempts that may run on, since the leader would hear that they don't.
    // Only an answer that a majority of controllers stored names any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leases: Vec<AttemptId>,

    // To a worker whose host goes down, once the leader knows of it: the attempts
    // that don't fall asleep.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ending: Option<Vec<AttemptId>>,
}

impl Ack {
    pub fn new(session: WorkerSession, sequence: NonZeroU64, controllers: Vec<Endpoint>) -> Self {
        Self {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence,
            controllers,
            leases: Vec::new(),
            ending: None,
        }
    }

    pub fn closed(session: WorkerSession, sequence: NonZeroU64) -> Self {
        Self::new(session, sequence, Vec::new())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Availability {
        NeverConnected = "never_connected",
        Online = "online",
        Offline = "offline",
        Revoked = "revoked",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    // Never ended its session, and is not heard from in this one yet or any
    // more; `report` is the last it sent.
    #[serde(default, skip_serializing_if = "is_default")]
    pub returning: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<Loss>,

    #[serde(default)]
    pub draining: bool,

    // Its host went down, and the worker should be back by then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub back_by: Option<UnixMillis>,

    #[serde(default)]
    pub lost: bool,

    // Joined after the state that the cluster was restored from.
    #[serde(default, skip_serializing_if = "is_default")]
    pub adopted: bool,

    // Known from before the restore, and not heard from since.
    #[serde(default, skip_serializing_if = "is_default")]
    pub awaited: bool,

    pub id: NodeId,

    pub role: Role,

    #[serde(default, skip_serializing_if = "Marks::is_empty")]
    pub marks: Marks,

    pub availability: Availability,

    pub agent: Option<AgentTag>,

    pub controller_epoch: Option<NonZeroU64>,

    pub last_sequence: Option<NonZeroU64>,

    pub observation_age_ms: Option<u64>,

    pub report: Option<Report>,
}

impl Node {
    pub fn serves(&self, required: &[Capability]) -> bool {
        self.availability == Availability::Online && self.reported(required)
    }

    // Whether the last report of this worker, online or not, has these.
    pub fn reported(&self, required: &[Capability]) -> bool {
        self.role == Role::Worker
            && self.availability != Availability::Revoked
            && self
                .report
                .as_ref()
                .is_some_and(|report| required.iter().all(|capability| report.has(*capability)))
    }
}
