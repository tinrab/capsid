use std::{collections::BTreeSet, fmt, net::Ipv4Addr, num::NonZeroU16, str::FromStr};

use capsid_protocol::forwarding;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, DesiredState, Instance, InstanceId, NetworkId, NodeId, ObservedState, ProjectId,
    PublishedPort, RequestId, ServiceId, StartupStage, Validate,
    error::{Error, Result},
    script,
};

pub const MAX_PORTS: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DnsLabel(String);

impl DnsLabel {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for DnsLabel {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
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
            return Err(Error::invalid(
                "private names must be lowercase DNS labels, excluding numeric labels, UUIDs, and localhost",
            ));
        }
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Display for DnsLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl TryFrom<String> for DnsLabel {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<DnsLabel> for String {
    fn from(value: DnsLabel) -> Self {
        value.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ServicePort {
    pub service: DnsLabel,

    pub port: NonZeroU16,
}

impl FromStr for ServicePort {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, port) = value
            .split_once(':')
            .ok_or_else(|| Error::invalid("expected private service NAME:PORT"))?;
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::invalid("invalid private TCP port"));
        }
        Ok(Self {
            service: name.parse()?,
            port: port
                .parse()
                .map_err(|_| Error::invalid("private TCP port must be between 1 and 65535"))?,
        })
    }
}

impl fmt::Display for ServicePort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.service, self.port)
    }
}

impl TryFrom<String> for ServicePort {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<ServicePort> for String {
    fn from(value: ServicePort) -> Self {
        value.to_string()
    }
}

impl ServicePort {
    fn validate_distinct(ports: &[Self]) -> Result<()> {
        let mut seen = BTreeSet::new();
        if ports.iter().any(|p| !seen.insert(p)) {
            return Err(Error::invalid("duplicate private service port"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    pub network: NetworkId,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provide: Vec<ServicePort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<ServicePort>,
}

impl Attachment {
    pub fn validate(&self) -> Result<()> {
        if self.provide.len() > MAX_PORTS || self.allow.len() > MAX_PORTS {
            return Err(Error::invalid(
                "private attachment exceeds 16 provided ports or access rules",
            ));
        }

        ServicePort::validate_distinct(&self.provide)?;
        ServicePort::validate_distinct(&self.allow)
    }
}

pub const MAX_SERVICES: usize = 64;

pub const MAX_NETWORKS: u64 = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSpec {
    pub name: DnsLabel,

    pub services: Vec<ServicePort>,
}

impl Validate for NetworkSpec {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        if self.services.is_empty() || self.services.len() > MAX_SERVICES {
            return Err(Error::invalid(
                "private network requires between 1 and 64 service ports",
            ));
        }
        ServicePort::validate_distinct(&self.services)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
    pub id: ServiceId,

    pub name: DnsLabel,

    pub address: Ipv4Addr,

    pub ports: Vec<NonZeroU16>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Network {
    pub id: NetworkId,

    pub project: ProjectId,

    pub name: DnsLabel,

    pub services: Vec<Service>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    pub network: Network,

    pub members: Vec<Member>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Denial {
    CallerInactive,

    NoServicePermission,

    NoReadyBackend,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionStatus {
    pub destination: ServicePort,

    pub ready_backends: Vec<InstanceId>,

    pub denial: Option<Denial>,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: NetworkSpec,
}

pub fn tcp_ports(
    published_ports: &[PublishedPort],
    exposed_ports: &[NonZeroU16],
    script_host: bool,
    attachment: Option<&Attachment>,
) -> Result<BTreeSet<NonZeroU16>> {
    let ports: BTreeSet<_> = published_ports
        .iter()
        .map(|p| p.guest_port)
        .chain(exposed_ports.iter().copied())
        .chain(script_host.then_some(script::CONTROL_PORT))
        .chain(
            attachment
                .into_iter()
                .flat_map(|a| a.provide.iter().map(|p| p.port)),
        )
        .collect();
    if ports.len() > forwarding::MAX_PORTS {
        return Err(Error::invalid(
            "too many combined private and published TCP ports",
        ));
    }
    Ok(ports)
}

pub fn active(instance: &Instance) -> bool {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectRequest {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub address: Ipv4Addr,

    pub port: NonZeroU16,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_rejects_ambiguous_names_ports_and_duplicates() -> Result {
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
            assert!(bad.parse::<DnsLabel>().is_err(), "{bad:?}");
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
    fn test_membership_does_not_imply_access_and_network_identity_is_fixed() -> Result {
        let id = NetworkId::new();
        let service = Service {
            id: ServiceId::new(),
            name: "db".parse()?,
            address: Ipv4Addr::new(198, 19, 0, 1),
            ports: vec![5432.try_into()?],
        };
        let network = Network {
            project: ProjectId::DEFAULT,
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
