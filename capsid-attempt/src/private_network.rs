use std::path::PathBuf;

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, StartupStage,
    private_network::{Attachment, ConnectRequest, Network},
};
use capsid_runtime::Purpose;
use serde::{Deserialize, Serialize};

use crate::{Snapshot, SupervisorConfig};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub attachment: Attachment,

    pub network: Network,

    // The worker's gateway, which chooses a backend for each connection.
    pub socket: PathBuf,
}

pub fn verify_source(
    root: &StateRoot,
    instance: &Instance,
    request: &ConnectRequest,
) -> Result<()> {
    let denied = || Error::denied("private source requires the current live application attempt");
    let config = SupervisorConfig::load(root, request.attempt)?;
    let status = Snapshot::load(root, request.attempt)?.ok_or_else(denied)?;
    if instance.id != request.instance
        || instance.attempt != request.attempt
        || instance.desired != DesiredState::Running
        || config.instance != instance.id
        || config.spec != instance.spec
        || !matches!(config.purpose, Purpose::Application)
        || !status.supervisor.is_live(&capsid_host::boot_id()?)?
        || !status.runtime.is_live()?
        || !matches!(
            status.observed,
            ObservedState::Running { .. }
                | ObservedState::Pending {
                    stage: StartupStage::Application,
                    ..
                }
        )
    {
        return Err(denied());
    }
    Ok(())
}
