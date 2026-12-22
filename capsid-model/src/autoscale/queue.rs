use serde::{Deserialize, Serialize};

use crate::{
    ReporterEpoch, ReporterId, RequestId, publication::PublicationTarget, time::UnixMillis,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Authority {
    pub reporter: ReporterId,

    pub epoch: ReporterEpoch,

    pub policy_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Activity {
    pub target: PublicationTarget,

    pub active: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub authority: Authority,

    pub sequence: u64,

    pub queued: u64,

    pub active: u64,

    pub oldest_waiting_ms: Option<u64>,

    pub workers: Vec<Activity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub report: Report,

    pub received_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "QueuePhase"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    Quiescing { deadline_at: UnixMillis },

    Idle,

    Cancelling { reason: String },

    Cancelled,

    Retiring { decision: RequestId },

    Completed,
}

impl Phase {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Cancelled | Self::Completed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "QueueRetirement"))]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    pub id: RequestId,

    pub target: PublicationTarget,

    pub policy_generation: u64,

    pub workload_generation: u64,

    pub authority: Authority,

    pub phase: Phase,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "QueueState"))]
#[serde(deny_unknown_fields)]
pub struct State {
    pub authority: Option<Authority>,

    pub observation: Option<Observation>,

    pub retirement: Option<Retirement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    pub request_id: RequestId,

    pub operation: Operation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Register {
        reporter: ReporterId,
    },

    Replace {
        expected: Authority,

        reporter: ReporterId,
    },

    Revoke {
        expected: Authority,
    },

    AcknowledgeIdle {
        authority: Authority,

        retirement: RequestId,

        target: PublicationTarget,
    },

    Cancel {
        retirement: RequestId,
    },

    AcknowledgeCancellation {
        authority: Authority,

        retirement: RequestId,

        target: PublicationTarget,
    },
}

#[cfg(test)]
mod tests {
    use capsid_core::{
        testing::Result,
        units::{KIB, bytes_usize},
    };

    use super::*;
    use crate::{AttemptId, InstanceId, RevisionId, workload::MAX_REPLICAS};

    #[test]
    fn test_a_report_of_the_most_workers_fits_an_api_request() -> Result {
        const MAX_REQUEST_BODY_BYTES: usize = bytes_usize(64 * KIB);
        let report = Report {
            authority: Authority {
                reporter: ReporterId::new(),
                epoch: ReporterEpoch::new(),
                policy_generation: u64::MAX,
            },
            sequence: u64::MAX,
            queued: u64::MAX,
            active: u64::MAX,
            oldest_waiting_ms: Some(u64::MAX),
            workers: (0..MAX_REPLICAS)
                .map(|_| Activity {
                    target: PublicationTarget {
                        revision: RevisionId::new(),
                        instance: InstanceId::new(),
                        attempt: AttemptId::new(),
                    },
                    active: u32::MAX,
                })
                .collect(),
        };
        assert!(serde_json::to_vec(&report)?.len() < MAX_REQUEST_BODY_BYTES);
        Ok(())
    }
}
