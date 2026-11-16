use std::{io, num::NonZeroU16};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{self, AttemptId, InstanceId, JobGroupId, NodeId, RequestId, WorkloadId},
    job::Run,
};

pub const MAX_GROUPS: usize = 128;

pub const MAX_MEMBERS: usize = 128;

pub const MAX_CONCURRENCY: u16 = 16;

pub const MAX_REQUESTS: usize = 8192;

pub const MAX_RETAINED_RUNS: usize = 32;

pub const MAX_MEMBER_REQUESTS: usize = MAX_RETAINED_RUNS + 1;

pub(crate) const DISPATCH_BUDGET: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,

    pub concurrency: NonZeroU16,
}

impl Spec {
    pub fn validate(&self) -> io::Result<()> {
        domain::validate_instance_name(&self.name)?;
        if self.concurrency.get() > MAX_CONCURRENCY {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "group concurrency must be 1..16",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    pub request_id: RequestId,

    pub spec: crate::workload::Spec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
    pub request_id: RequestId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Active,

    Cancelling,

    Cancelled,

    Removing,

    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    pub id: JobGroupId,

    pub spec: Spec,

    pub state: State,

    pub(crate) last_dispatch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    Pending,

    Unknown,

    Succeeded,

    Failed,

    Cancelled,

    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Member {
    pub workload: WorkloadId,

    pub name: String,

    pub submission: RequestId,

    pub queue_order: u64,

    pub admitted: bool,

    pub run: Run,

    pub instance: Option<InstanceId>,

    pub attempt: Option<AttemptId>,

    pub worker: Option<NodeId>,

    pub removed: bool,

    pub blocked: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    pub group: Group,

    pub progress: Progress,

    pub occupied: usize,

    pub queued: usize,

    pub members: Vec<Member>,
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_concurrency_limit_is_reported_as_invalid_input()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut spec = Spec {
            name: "batch".into(),
            concurrency: MAX_CONCURRENCY.try_into()?,
        };
        spec.validate()?;
        spec.concurrency = (MAX_CONCURRENCY + 1).try_into()?;
        let error = spec
            .validate()
            .err()
            .ok_or("accepted excessive concurrency")?;
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(
            serde_json::from_value::<Spec>(serde_json::json!({"name":"batch", "concurrency":0}))
                .is_err()
        );
        Ok(())
    }
}
