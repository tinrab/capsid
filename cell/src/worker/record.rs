use serde::{Deserialize, Serialize};

use cell_model::{AttemptId, InstanceId, ObservedState, ProcessIdentity, time::BootId};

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

    pub host_boot_id: BootId,

    pub supervisor: Option<ProcessIdentity>,

    pub observed: ObservedState,

    #[serde(default)]
    pub cleanup: CleanupState,
}
