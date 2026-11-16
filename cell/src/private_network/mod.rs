use std::{
    collections::BTreeSet,
    fmt, io,
    net::Ipv4Addr,
    num::NonZeroU16,
    path::{Path, PathBuf},
    str::FromStr,
};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, Instance, InstanceId, NetworkId, NodeId, RequestId, ServiceId},
    ports::PublishedPort,
    runtime::Channel,
};

pub(crate) fn gateway_memory_mib(attached: bool) -> u64 {
    if attached { 64 } else { 0 }
}

pub const MAX_SERVICES: usize = 64;

pub const MAX_PORTS: usize = 16;

pub(crate) fn tcp_ports(
    published_ports: &[PublishedPort],
    attachment: Option<&Attachment>,
) -> io::Result<BTreeSet<NonZeroU16>> {
    let ports: BTreeSet<_> = published_ports
        .iter()
        .map(|p| p.guest_port)
        .chain(
            attachment
                .into_iter()
                .flat_map(|a| a.provide.iter().map(|p| p.port)),
        )
        .collect();
    if ports.len() > cell_protocol::forwarding::MAX_PORTS {
        return Err(io::Error::other(
            "too many combined private and published TCP ports",
        ));
    }
    Ok(ports)
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Name(String);

impl Name {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for Name {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
        if value.is_empty()
            || value.len() > 63
            || value == "localhost"
            || value.bytes().all(|b| b.is_ascii_digit())
            || value.parse::<NetworkId>().is_ok()
            || !value.bytes().all(|b| alnum(b) || b == b'-')
            || !value.as_bytes().first().is_some_and(|&b| alnum(b))
            || !value.as_bytes().last().is_some_and(|&b| alnum(b))
        {
            return Err(invalid(
                "private names must be lowercase DNS labels, excluding numeric labels, UUIDs, and localhost",
            ));
        }
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl TryFrom<String> for Name {
    type Error = io::Error;

    fn try_from(value: String) -> io::Result<Self> {
        value.parse()
    }
}

impl From<Name> for String {
    fn from(value: Name) -> Self {
        value.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ServicePort {
    pub service: Name,

    pub port: NonZeroU16,
}

impl FromStr for ServicePort {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let (name, port) = value
            .split_once(':')
            .ok_or_else(|| invalid("expected private service NAME:PORT"))?;
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid("invalid private TCP port"));
        }
        Ok(Self {
            service: name.parse()?,
            port: port
                .parse()
                .map_err(|_| invalid("private TCP port must be between 1 and 65535"))?,
        })
    }
}

impl fmt::Display for ServicePort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.service, self.port)
    }
}

impl TryFrom<String> for ServicePort {
    type Error = io::Error;

    fn try_from(value: String) -> io::Result<Self> {
        value.parse()
    }
}

impl From<ServicePort> for String {
    fn from(value: ServicePort) -> Self {
        value.to_string()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSpec {
    pub name: Name,

    pub services: Vec<ServicePort>,
}

impl NetworkSpec {
    pub fn validate(&self) -> io::Result<()> {
        if self.services.is_empty() || self.services.len() > MAX_SERVICES {
            return Err(invalid(
                "private network requires between 1 and 64 service ports",
            ));
        }
        distinct(&self.services)
    }
}

fn distinct(ports: &[ServicePort]) -> io::Result<()> {
    let mut seen = BTreeSet::new();
    if ports.iter().any(|p| !seen.insert(p)) {
        return Err(invalid("duplicate private service port"));
    }
    Ok(())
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

pub(crate) fn ready(instance: &Instance) -> bool {
    use crate::domain::{DesiredState, ObservedState};
    instance.desired == DesiredState::Running
        && (matches!(
            instance.observed,
            ObservedState::Running {
                application_ready: true,
                ..
            }
        ) || (instance.spec.process.readiness.is_none()
            && matches!(instance.observed, ObservedState::Running { .. })))
}

impl Network {
    pub fn service(&self, port: &ServicePort) -> io::Result<&Service> {
        self.services
            .iter()
            .find(|s| s.name == port.service && s.ports.contains(&port.port))
            .ok_or_else(|| {
                invalid("private service or port is not declared in the selected network")
            })
    }

    pub fn validate_attachment(&self, attachment: &Attachment) -> io::Result<()> {
        attachment.validate()?;
        if attachment.network != self.id {
            return Err(invalid("private attachment belongs to another network"));
        }

        for port in attachment.provide.iter().chain(&attachment.allow) {
            self.service(port)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    pub network: NetworkId,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provide: Vec<ServicePort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<ServicePort>,
}

impl Attachment {
    pub fn validate(&self) -> io::Result<()> {
        if self.provide.len() > MAX_PORTS || self.allow.len() > MAX_PORTS {
            return Err(invalid(
                "private attachment exceeds 16 provided ports or access rules",
            ));
        }

        distinct(&self.provide)?;
        distinct(&self.allow)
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

#[cfg(target_os = "linux")]
pub(crate) fn verify_source(
    root: &Path,
    instance: &Instance,
    request: &ConnectRequest,
) -> io::Result<()> {
    use crate::{
        domain::{DesiredState, ObservedState, StartupStage},
        host,
        supervisor::{self, ProcessState, SupervisorConfig},
    };
    let directory = root.join("attempts").join(request.attempt.to_string());
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    let status: supervisor::Snapshot = host::read_json(&directory.join("status.json"))?;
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
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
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

#[cfg(target_os = "linux")]
pub(crate) mod gateway;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_combined_port_limit_is_checked_before_image_acquisition()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut run: crate::domain::RunSpec = serde_json::from_value(serde_json::json!({
            "name":"ports", "image":"hello", "resources":crate::domain::ResourceLimits::default(),
            "private_network":{"network":NetworkId::new(), "provide":["db:5432"]}
        }))?;
        run.published_ports = (1..=16)
            .map(|n| format!("{}:{}", 10000 + n, 20000 + n).parse())
            .collect::<Result<_, _>>()?;
        assert!(run.validate().is_err());
        run.published_ports[0].guest_port = 5432.try_into()?;
        run.validate()?;
        assert_eq!(
            tcp_ports(&run.published_ports, run.private_network.as_ref())?.len(),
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
