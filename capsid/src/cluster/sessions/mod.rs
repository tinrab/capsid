use std::num::NonZeroU64;

use capsid_model::{
    AgentTag, NodeId,
    cluster::{Endpoint, Role, WorkerSession},
    failure::Loss,
    time::BootId,
    versions,
};
use serde::{Deserialize, Serialize};

use capsid_store::{
    controller::failure::WorkerPresence,
    node::{Capability, Report},
};

pub(crate) const LIVE_MS: u64 = 10_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Connect {
    pub(crate) protocol: u32,
    pub(crate) agent: AgentTag,
    pub(crate) boot_id: BootId,
    pub(crate) last_controller_epoch: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Connected {
    pub(crate) protocol: u32,
    pub(crate) session: WorkerSession,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Heartbeat {
    pub(crate) protocol: u32,
    pub(crate) session: WorkerSession,
    pub(crate) sequence: NonZeroU64,
    pub(crate) report: Report,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Disconnect {
    pub(crate) protocol: u32,
    pub(crate) session: WorkerSession,
    pub(crate) sequence: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ack {
    pub(crate) volumes: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) controllers: Vec<Endpoint>,
    pub(crate) protocol: u32,
    pub(crate) session: WorkerSession,
    pub(crate) sequence: NonZeroU64,
}

impl Ack {
    pub(crate) fn new(
        session: WorkerSession,
        sequence: NonZeroU64,
        volumes: bool,
        controllers: Vec<Endpoint>,
    ) -> Self {
        Self {
            volumes,
            controllers,
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence,
        }
    }

    pub(crate) fn closed(session: WorkerSession, sequence: NonZeroU64) -> Self {
        Self::new(session, sequence, false, Vec::new())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    NeverConnected,

    Online,

    Offline,

    Revoked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) loss: Option<Loss>,

    #[serde(default)]
    pub draining: bool,

    #[serde(default)]
    pub lost: bool,

    pub id: NodeId,

    pub(crate) role: Role,

    pub availability: Availability,

    pub(crate) agent: Option<AgentTag>,

    pub(crate) controller_epoch: Option<NonZeroU64>,

    pub(crate) last_sequence: Option<NonZeroU64>,

    pub(crate) observation_age_ms: Option<u64>,

    pub report: Option<Report>,
}

impl Node {
    pub(crate) fn serves(&self, required: &[Capability]) -> bool {
        self.role == Role::Worker
            && self.availability == Availability::Online
            && self
                .report
                .as_ref()
                .is_some_and(|report| required.iter().all(|capability| report.has(*capability)))
    }

    pub(crate) fn worker_presence(&self) -> Option<WorkerPresence> {
        (self.role == Role::Worker).then(|| WorkerPresence {
            node: self.id,
            online: self.availability == Availability::Online,
            reported: self.report.is_some(),
        })
    }
}

#[cfg(test)]
mod tests;
