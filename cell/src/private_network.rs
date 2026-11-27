use std::{
    net::Ipv4Addr,
    num::NonZeroU16,
    path::{Path, PathBuf},
};

use cell_model::{
    AttemptId, Instance, InstanceId, ServiceId,
    private_network::{Attachment, Network},
};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    host::StateLayout,
    runtime::{Channel, Purpose},
};

pub(crate) fn active(instance: &Instance) -> bool {
    use cell_model::{DesiredState, ObservedState, StartupStage};
    instance.desired == DesiredState::Running
        && matches!(
            instance.observed,
            ObservedState::Running { .. }
                | ObservedState::Pending {
                    stage: StartupStage::Application,
                    ..
                }
        )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub attachment: Attachment,

    pub network: Network,

    pub api_socket: PathBuf,

    pub gateway_kind: GatewayKind,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayKind {
    #[default]
    ControllerApi,

    WorkerRelay,
}

pub(crate) fn verify_source(
    root: &Path,
    instance: &Instance,
    request: &ConnectRequest,
) -> Result<()> {
    use cell_model::{DesiredState, ObservedState, StartupStage};

    use crate::{
        host,
        supervisor::{self, ProcessState, SupervisorConfig},
    };
    let directory = root.attempt(request.attempt);
    let config: SupervisorConfig = host::read_json(&directory.supervisor())?;
    let status: supervisor::Snapshot = host::read_json(&directory.status())?;
    let vmm_live = match &status.runtime {
        ProcessState::Running { process } => host::process_is_live(process)?,
        _ => false,
    };
    if instance.id != request.instance
        || instance.attempt != request.attempt
        || instance.desired != DesiredState::Running
        || config.instance != instance.id
        || config.attempt != instance.attempt
        || config.spec != instance.spec
        || !matches!(config.purpose, Purpose::Application)
        || status.attempt != request.attempt
        || status.host_boot_id != host::boot_id()?
        || !host::process_is_live(&status.supervisor)?
        || !vmm_live
        || !matches!(
            status.observed,
            ObservedState::Running { .. }
                | ObservedState::Pending {
                    stage: StartupStage::Application,
                    ..
                }
        )
    {
        return Err(Error::denied(
            "private source requires the current live application attempt",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectRequest {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub address: Ipv4Addr,

    pub port: NonZeroU16,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub service: ServiceId,

    pub attempt: AttemptId,

    pub channel: Channel,

    pub port: NonZeroU16,
}

#[cfg(test)]
mod tests {
    use cell_model::NetworkId;

    use crate::testing::Result;

    #[test]
    fn test_combined_port_limit_is_checked_before_image_acquisition() -> Result {
        let mut run: cell_model::RunSpec = serde_json::from_value(serde_json::json!({
            "name":"ports", "image":"hello", "resources":cell_model::Resources::default(),
            "private_network":{"network":NetworkId::new(), "provide":["db:5432"]}
        }))?;
        run.launch.published_ports = (1..=16)
            .map(|n| format!("{}:{}", 10000 + n, 20000 + n).parse())
            .collect::<Result<_, _>>()?;
        assert!(run.validate().is_err());
        run.launch.published_ports[0].guest_port = 5432.try_into()?;
        run.validate()?;
        assert_eq!(
            cell_model::private_network::tcp_ports(
                &run.launch.published_ports,
                run.launch.private_network.as_ref()
            )?
            .len(),
            16
        );
        Ok(())
    }
}
