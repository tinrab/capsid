use std::{
    num::NonZeroU16,
    path::{Path, PathBuf},
};

use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, ServiceId, StartupStage,
    private_network::{Attachment, ConnectRequest, HttpRule, Identity, Network},
};
use capsid_runtime::{Channel, Purpose};
use serde::{Deserialize, Serialize};

use crate::{ProcessState, Snapshot, SupervisorConfig};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub attachment: Attachment,

    pub network: Network,

    pub api_socket: PathBuf,

    pub gateway_kind: GatewayKind,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayKind {
    #[default]
    ControllerApi,

    WorkerRelay,
}

pub fn verify_source(root: &Path, instance: &Instance, request: &ConnectRequest) -> Result<()> {
    let directory = root.attempt(request.attempt);
    let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
    let status: Snapshot = capsid_host::read_json(&directory.status())?;
    let runtime_live = match &status.runtime {
        ProcessState::Running { process } => capsid_host::process_is_live(process)?,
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
        || status.host_boot_id != capsid_host::boot_id()?
        || !capsid_host::process_is_live(&status.supervisor)?
        || !runtime_live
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub service: ServiceId,

    pub attempt: AttemptId,

    pub channel: Channel,

    pub port: NonZeroU16,

    // The port's HTTP rules, which the caller's gateway enforces on a host
    // without workers, and the caller as they name it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub http: Vec<HttpRule>,

    pub caller: Identity,
}

#[cfg(test)]
mod tests {
    use capsid_model::{NetworkId, Resources, RunSpec, Validate, private_network::tcp_ports};
    use serde_json::json;

    use capsid_core::testing::Result;

    #[test]
    fn test_combined_port_limit_is_checked_before_image_acquisition() -> Result {
        let mut run: RunSpec = serde_json::from_value(json!({
            "name":"ports", "image":"hello", "resources":Resources::default(),
            "private_network":{"network":NetworkId::new(), "provide":["db:5432"]}
        }))?;
        run.launch.published_ports = (1..=16)
            .map(|n| format!("{}:{}", 10000 + n, 20000 + n).parse())
            .collect::<Result<_, _>>()?;
        assert!(run.validate().is_err());
        run.launch.published_ports[0].guest_port = 5432.try_into()?;
        run.validate()?;
        assert_eq!(
            tcp_ports(
                &run.launch.published_ports,
                &run.launch.exposed_ports,
                false,
                run.launch.private_network.as_ref()
            )?
            .len(),
            16
        );
        Ok(())
    }
}
