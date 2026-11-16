use std::{
    net::Ipv4Addr,
    num::NonZeroU16,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AttemptId, Instance, InstanceId, NetworkId, NodeId, RequestId, ServiceId,
        private_network::{Attachment, Name, ServicePort},
    },
    error::{Error, Result},
    host::StateLayout,
    runtime::Channel,
};

pub const MAX_SERVICES: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSpec {
    pub name: Name,

    pub services: Vec<ServicePort>,
}

impl NetworkSpec {
    pub fn validate(&self) -> Result<()> {
        if self.services.is_empty() || self.services.len() > MAX_SERVICES {
            return Err(Error::invalid(
                "private network requires between 1 and 64 service ports",
            ));
        }
        ServicePort::validate_distinct(&self.services)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
    pub id: ServiceId,

    pub name: Name,

    pub address: Ipv4Addr,

    pub ports: Vec<NonZeroU16>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Network {
    pub id: NetworkId,

    pub name: Name,

    pub services: Vec<Service>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Inspection {
    pub network: Network,

    pub members: Vec<Member>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Member {
    pub instance: InstanceId,

    pub name: String,

    pub attempt: AttemptId,

    pub worker: Option<NodeId>,

    pub active: bool,

    pub ready: bool,

    pub attachment: Attachment,

    pub denial: Option<Denial>,

    pub connections: Vec<ConnectionStatus>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Denial {
    CallerInactive,

    NoServicePermission,

    NoReadyBackend,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConnectionStatus {
    pub destination: ServicePort,

    pub ready_backends: Vec<InstanceId>,

    pub denial: Option<Denial>,
}

pub(crate) fn active(instance: &Instance) -> bool {
    use crate::domain::{DesiredState, ObservedState, StartupStage};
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

impl Network {
    pub fn service(&self, port: &ServicePort) -> Result<&Service> {
        self.services
            .iter()
            .find(|s| s.name == port.service && s.ports.contains(&port.port))
            .ok_or_else(|| {
                Error::invalid("private service or port is not declared in the selected network")
            })
    }

    pub fn validate_attachment(&self, attachment: &Attachment) -> Result<()> {
        attachment.validate()?;
        if attachment.network != self.id {
            return Err(Error::invalid(
                "private attachment belongs to another network",
            ));
        }

        for port in attachment.provide.iter().chain(&attachment.allow) {
            self.service(port)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: NetworkSpec,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,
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
    use crate::{
        domain::{DesiredState, ObservedState, StartupStage},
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
        || !matches!(config.purpose, supervisor::Purpose::Application)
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

pub(crate) mod gateway;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_combined_port_limit_is_checked_before_image_acquisition()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut run: crate::domain::RunSpec = serde_json::from_value(serde_json::json!({
            "name":"ports", "image":"hello", "resources":crate::domain::Resources::default(),
            "private_network":{"network":NetworkId::new(), "provide":["db:5432"]}
        }))?;
        run.launch.published_ports = (1..=16)
            .map(|n| format!("{}:{}", 10000 + n, 20000 + n).parse())
            .collect::<Result<_, _>>()?;
        assert!(run.validate().is_err());
        run.launch.published_ports[0].guest_port = 5432.try_into()?;
        run.validate()?;
        assert_eq!(
            crate::domain::private_network::tcp_ports(
                &run.launch.published_ports,
                run.launch.private_network.as_ref()
            )?
            .len(),
            16
        );
        Ok(())
    }

    #[test]
    fn test_rejects_ambiguous_names_ports_and_duplicates() -> Result<(), Box<dyn std::error::Error>>
    {
        for bad in [
            "",
            "DB",
            "a.b",
            "-db",
            "db-",
            "a_b",
            "a\0b",
            "localhost",
            "123",
            "00000000-0000-0000-0000-000000000001",
        ] {
            assert!(bad.parse::<Name>().is_err(), "{bad:?}");
        }
        for bad in ["db", "db:0", "db:65536", "db:-1", "db:+1", "db:1:2"] {
            assert!(bad.parse::<ServicePort>().is_err(), "{bad}");
        }
        let port: ServicePort = "db:5432".parse()?;
        assert_eq!(serde_json::to_string(&port)?, "\"db:5432\"");
        assert!(
            NetworkSpec {
                name: "app".parse()?,
                services: vec![port.clone(), port]
            }
            .validate()
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_membership_does_not_imply_access_and_network_identity_is_fixed()
    -> Result<(), Box<dyn std::error::Error>> {
        let id = NetworkId::new();
        let service = Service {
            id: ServiceId::new(),
            name: "db".parse()?,
            address: Ipv4Addr::new(198, 19, 0, 1),
            ports: vec![5432.try_into()?],
        };
        let network = Network {
            id,
            name: "app".parse()?,
            services: vec![service],
        };
        let mut attachment = Attachment {
            network: id,
            provide: vec![],
            allow: vec![],
        };
        network.validate_attachment(&attachment)?;
        assert!(attachment.allow.is_empty());
        attachment.allow.push("db:5433".parse()?);
        assert!(network.validate_attachment(&attachment).is_err());
        attachment.allow.clear();
        attachment.network = NetworkId::new();
        assert!(network.validate_attachment(&attachment).is_err());
        Ok(())
    }
}
