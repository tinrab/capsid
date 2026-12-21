use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    BackupId, NodeId, ProjectId, RequestId, Validate, VolumeId,
    access::Principal,
    error::{Error, Result},
    job::schedule::Schedule,
    time::UnixMillis,
    volume::Spec,
};

// Manual and scheduled backups of one volume together.
pub const MAX_PER_VOLUME: u64 = 64;

pub const MAX_KEEP: u16 = 32;

// How long a guest keeps a volume frozen while its worker copies it.
pub const FREEZE_MS: u64 = 30_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,
    Ready,
    Failed { reason: String },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Creating = "creating",
        Ready = "ready",
        Failed = "failed",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Creating => StateKind::Creating,
            Self::Ready => StateKind::Ready,
            Self::Failed { .. } => StateKind::Failed,
        }
    }
}

// A copy of a volume's data on the controllers, from which any worker can
// create a volume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Backup {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: BackupId,

    pub project: ProjectId,

    pub request_id: RequestId,

    pub name: Option<String>,

    pub volume: VolumeId,

    pub volume_name: String,

    // The worker that held the volume when the backup was requested.
    pub worker: NodeId,

    pub spec: Spec,

    pub scheduled: bool,

    pub requested_at: UnixMillis,

    pub taken_at: Option<UnixMillis>,

    pub state: State,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

// Backups on a cron schedule, of which the newest `keep` stay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub schedule: String,

    pub keep: u16,
}

impl Policy {
    pub fn schedule(&self) -> Result<Schedule> {
        Schedule::create(&self.schedule, None)
    }
}

impl Validate for Policy {
    fn validate(&self) -> Result<()> {
        self.schedule()?;
        if self.keep == 0 || self.keep > MAX_KEEP {
            return Err(Error::invalid(format!(
                "a backup schedule keeps between 1 and {MAX_KEEP} backups"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PolicyRequest {
    pub request_id: RequestId,

    pub policy: Option<Policy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    pub request_id: RequestId,

    pub backup: String,

    // The worker for the new volume; by default the old volume's worker, or
    // any worker with room when that one is lost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_backup_policy_needs_a_cron_schedule_and_a_bounded_count() -> Result {
        let policy = |schedule: &str, keep| Policy {
            schedule: schedule.into(),
            keep,
        };
        policy("*/5 * * * *", 3).validate()?;
        assert!(policy("often", 3).validate().is_err());
        assert!(policy("* * * * *", 0).validate().is_err());
        assert!(policy("* * * * *", MAX_KEEP + 1).validate().is_err());
        Ok(())
    }
}
