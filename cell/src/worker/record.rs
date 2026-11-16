use serde::{Deserialize, Serialize};

use crate::domain::{AttemptId, InstanceId, ObservedState, ProcessIdentity};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupState {
    #[default]
    Pending,

    TerminationConfirmed,

    ResourcesRemoved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRecord {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub host_boot_id: String,

    pub supervisor: Option<ProcessIdentity>,

    pub observed: ObservedState,

    #[serde(default)]
    pub cleanup: CleanupState,
}
