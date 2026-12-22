use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{AttemptId, InstanceId, ObservedState, ProcessIdentity, time::BootId};

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum CleanupState {
        #[default]
        Pending = "pending",
        TerminationConfirmed = "termination_confirmed",
        ResourcesRemoved = "resources_removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkerRecord {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub host_boot_id: BootId,

    pub supervisor: Option<ProcessIdentity>,

    pub observed: ObservedState,

    #[serde(default)]
    pub cleanup: CleanupState,
}
