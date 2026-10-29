//! Named private TCP services, independent of guest internet access.

use crate::domain::{NetworkId, RequestId, ServiceId};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fmt, io, net::Ipv4Addr, num::NonZeroU16, str::FromStr};

/// Private networking contract shared by the API and guest runtime.
pub const VERSION: u32 = cell_protocol::PRIVATE_NETWORK_VERSION;
/// Conservative allowance for one bounded TCP gateway and its connection threads.
pub(crate) fn gateway_memory_mib(attached: bool) -> u64 {
    if attached { 64 } else { 0 }
}
/// Bound services, attachments, and access rules before admission.
pub const MAX_SERVICES: usize = 64;
/// Maximum declared ports or access rules per attachment.
pub const MAX_PORTS: usize = 16;
/// IPv4 range used only for synthetic service destinations inside guest networks.
pub const SERVICE_PREFIX: &str = "198.19.0.0/16";

/// Validate the guest forwarding limit across both ways of declaring listening ports.
pub(crate) fn tcp_ports(
    published_ports: &[crate::ports::PublishedPort],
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

/// A lowercase DNS label, scoped to a private network.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Name(String);
impl Name {
    /// Original validated label.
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

/// A named service and its permitted TCP destination port, encoded as NAME:PORT.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ServicePort {
    /// Network-scoped service label.
    pub service: Name,
    /// Explicit TCP destination.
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

/// Immutable service names and ports owned by one private network.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSpec {
    /// Operator-selected network label.
    pub name: Name,
    /// Service/port pairs admitted in this network.
    pub services: Vec<ServicePort>,
}
impl NetworkSpec {
    /// Validate the complete declaration before assigning identities or addresses.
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

/// One immutable service identity and synthetic address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
    /// Never reused for another service.
    pub id: ServiceId,
    /// Network-scoped DNS label.
    pub name: Name,
    /// Never reassigned to another service in this controller lineage.
    pub address: Ipv4Addr,
    /// Declared TCP destinations.
    pub ports: Vec<NonZeroU16>,
}
/// Durable private network catalogue entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Network {
    /// Immutable identity selected by attachments.
    pub id: NetworkId,
    /// Operator-visible label.
    pub name: Name,
    /// Services reserved for this network's lifetime.
    pub services: Vec<Service>,
}

/// Current network membership without supervisor paths or credentials.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Inspection {
    /// Durable names, identities, addresses, and listening ports.
    pub network: Network,
    /// Retained attachments, including stopped members that prevent removal.
    pub members: Vec<Member>,
}

/// One retained attachment and its current connection eligibility.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Member {
    /// Instance identity.
    pub instance: crate::domain::InstanceId,
    /// Operator-selected instance name.
    pub name: String,
    /// Current boot identity.
    pub attempt: crate::domain::AttemptId,
    /// Execution worker, or the controller's local worker.
    pub worker: Option<crate::domain::NodeId>,
    /// Whether this attempt may initiate private connections.
    pub active: bool,
    /// Whether this attempt may receive connections to its provided services.
    pub ready: bool,
    /// Fixed provided ports and caller permissions.
    pub attachment: Attachment,
    /// Why this member cannot currently initiate a private connection.
    pub denial: Option<Denial>,
    /// Current ready targets for each explicitly permitted service port.
    pub connections: Vec<ConnectionStatus>,
}

/// Credential-free connection diagnosis derived from current durable intent.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Denial {
    /// The source attempt is stopped, removed, or no longer observed active.
    CallerInactive,
    /// Membership has no explicitly allowed service ports.
    NoServicePermission,
    /// A permitted service currently has no ready destination.
    NoReadyBackend,
}

/// Inspection of one declared caller permission.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConnectionStatus {
    /// Network-scoped service and destination port.
    pub destination: ServicePort,
    /// Ready instance identities, subject to live worker authentication at admission.
    pub ready_backends: Vec<crate::domain::InstanceId>,
    /// Current admission problem, if any.
    pub denial: Option<Denial>,
}

pub(crate) fn active(instance: &crate::domain::Instance) -> bool {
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

pub(crate) fn ready(instance: &crate::domain::Instance) -> bool {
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
    /// Resolve a declared pair without consulting another network's names.
    pub fn service(&self, port: &ServicePort) -> io::Result<&Service> {
        self.services
            .iter()
            .find(|s| s.name == port.service && s.ports.contains(&port.port))
            .ok_or_else(|| {
                invalid("private service or port is not declared in the selected network")
            })
    }
    /// Check attachment authority before acquisition or VM creation.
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
/// Fixed attachment and service permissions selected for one instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    /// Resolved network identity, immune to subsequent name reuse.
    pub network: NetworkId,
    /// TCP services provided by this workload; no host port is published.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provide: Vec<ServicePort>,
    /// Explicitly allowed service/port connections.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<ServicePort>,
}
impl Attachment {
    /// Validate bounded declarations independently of catalogue access.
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
/// Replay-safe creation of one network and its immutable services.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Stable mutation identity.
    pub request_id: RequestId,
    /// Names and ports to reserve.
    pub spec: NetworkSpec,
}
/// Replay-safe network removal; retained instances and pending runs hold attachments.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Stable mutation identity.
    pub request_id: RequestId,
}

/// Trusted launch context supplied by the worker, never by the guest.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    /// Instance that owns this source network namespace.
    pub instance: crate::domain::InstanceId,
    /// Current source boot identity.
    pub attempt: crate::domain::AttemptId,
    /// Immutable source access rules.
    pub attachment: Attachment,
    /// Worker-validated immutable service catalogue for local DNS.
    pub network: Network,
    /// Host-only controller socket used for connection authorization.
    pub api_socket: std::path::PathBuf,
    /// Host-side socket protocol. Older local supervisors use the HTTP API.
    #[serde(default)]
    pub gateway_kind: GatewayKind,
}

/// Transport from an attachment namespace to its trusted worker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayKind {
    /// Standalone controller's protected HTTP socket.
    #[default]
    ControllerApi,
    /// Enrolled worker's bounded private stream listener.
    WorkerRelay,
}

/// Check actual application ownership before authorizing a source connection.
#[cfg(target_os = "linux")]
pub(crate) fn verify_source(
    root: &std::path::Path,
    instance: &crate::domain::Instance,
    request: &ConnectRequest,
) -> io::Result<()> {
    use crate::{
        domain::{DesiredState, ObservedState, StartupStage},
        host,
        supervisor::{self, SupervisorConfig, VmmState},
    };
    let directory = root.join("attempts").join(request.attempt.to_string());
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    let status: supervisor::Snapshot = host::read_json(&directory.join("status.json"))?;
    let vmm_live = match &status.vmm {
        VmmState::Running { process } => host::process_is_live(process)?,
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

/// Source-scoped request made only by a trusted worker gateway.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectRequest {
    /// Calling instance, determined by the worker-owned attachment.
    pub instance: crate::domain::InstanceId,
    /// Calling run attempt.
    pub attempt: crate::domain::AttemptId,
    /// Original synthetic destination before namespace NAT.
    pub address: Ipv4Addr,
    /// Original TCP destination port.
    pub port: NonZeroU16,
}
/// One currently authorized, ready local guest destination.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    /// Immutable private service identity.
    pub service: ServiceId,
    /// Current destination run attempt.
    pub attempt: crate::domain::AttemptId,
    /// Controller-derived local Firecracker vsock endpoint.
    pub socket: std::path::PathBuf,
    /// Declared private guest port.
    pub port: NonZeroU16,
}

#[cfg(target_os = "linux")]
pub(crate) mod gateway;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn combined_port_limit_is_checked_before_image_acquisition()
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
    fn rejects_ambiguous_names_ports_and_duplicates() -> Result<(), Box<dyn std::error::Error>> {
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
    fn membership_does_not_imply_access_and_network_identity_is_fixed()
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

#[cfg(test)]
mod compatibility_tests {
    #[test]
    fn omitted_private_attachment_preserves_legacy_launch_shape()
    -> Result<(), Box<dyn std::error::Error>> {
        let value = serde_json::json!({"name":"legacy","image":"hello","resources":crate::domain::ResourceLimits::default()});
        let run: crate::domain::RunSpec = serde_json::from_value(value)?;
        assert!(run.private_network.is_none());
        assert!(serde_json::to_value(&run)?.get("private_network").is_none());
        Ok(())
    }
}
