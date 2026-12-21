use std::num::NonZeroU16;

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, JobGroupId, Name, NodeId, ProjectId, RequestId, Validate, WorkloadId,
    error::{Error, Result},
    job::Run,
    placement::Blocked,
    workload::{self, MAX_REPLICAS},
};

pub const MAX_GROUPS: u64 = 128;

// The members that have yet to finish.
pub const MAX_UNFINISHED: u64 = 512;

pub const MAX_MEMBERS: u64 = 2048;

pub const MAX_CONCURRENCY: u16 = MAX_REPLICAS;

pub const MAX_REQUESTS: u64 = 8192;

pub const MAX_RETAINED_RUNS: u64 = 32;

pub const MAX_MEMBER_REQUESTS: u64 = MAX_RETAINED_RUNS + 1;

pub const DISPATCH_BUDGET: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    pub concurrency: NonZeroU16,
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        if self.concurrency.get() > MAX_CONCURRENCY {
            return Err(Error::invalid(format!(
                "group concurrency must be 1..{MAX_CONCURRENCY}"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    pub request_id: RequestId,

    pub spec: workload::Spec,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum State {
        Active = "active",
        Cancelling = "cancelling",
        Cancelled = "cancelled",
        Removing = "removing",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Group {
    pub id: JobGroupId,

    pub project: ProjectId,

    pub spec: Spec,

    pub state: State,

    pub last_dispatch: u64,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Progress {
        Pending = "pending",
        Unknown = "unknown",
        Succeeded = "succeeded",
        Failed = "failed",
        Cancelled = "cancelled",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

    pub blocked: Option<Blocked>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Inspection {
    pub group: Group,

    pub progress: Progress,

    pub occupied: usize,

    pub queued: usize,

    pub members: Vec<Member>,
}

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result};

    use super::*;
    use crate::testing::valid_name;

    #[test]
    fn test_concurrency_limit_is_reported_as_invalid_input() -> Result {
        let mut spec = Spec {
            name: valid_name("batch"),
            concurrency: MAX_CONCURRENCY.try_into()?,
        };
        spec.validate()?;
        spec.concurrency = (MAX_CONCURRENCY + 1).try_into()?;
        let error = spec
            .validate()
            .err()
            .ok_or("accepted excessive concurrency")?;
        assert_eq!(error.category(), Category::InvalidInput);
        assert!(
            serde_json::from_value::<Spec>(serde_json::json!({"name":"batch", "concurrency":0}))
                .is_err()
        );
        Ok(())
    }
}
