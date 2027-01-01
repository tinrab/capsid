mod address;
mod http;
mod routes;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::Ipv4Addr,
    num::NonZeroU16,
    str::FromStr,
    time::Duration,
};

use capsid_core::{is_default, named_enum, string_newtype};
use capsid_protocol::{forwarding, name::NameRule};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, DesiredState, Instance, InstanceId, LedgerId, Name, NetworkId, NodeId, ProjectId,
    PublishedPort, RequestId, ServiceId, Validate,
    cluster::Labels,
    error::{Error, Result},
    project::path_names,
};

pub use self::{
    address::{
        Destination, names_one, of_first_replica, of_holder, of_instance, service_addresses,
    },
    http::{CALLER_HEADER, HttpRequest, HttpRule, Identity, normalize_path},
    routes::{
        Backend, CallRoute, Canary, DurableRoute, Endpoint, Fencing, LedgerRoute, LedgerTerms,
        Routes, Seat, ServeRoute, ShardRoute, Sleeper, Way,
    },
};

// How long a call waits for a replica.
pub const HOLD_TIMEOUT: Duration = Duration::from_mins(1);

pub const MAX_PORTS: usize = 16;

const MAX_HTTP_RULES: usize = 32;

const MAX_CALLERS: usize = 16;

string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct DnsLabel(String);
    error = Error;
}

const PRIVATE_NAME: NameRule = NameRule::dns_label("a private name");

impl DnsLabel {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        PRIVATE_NAME.validate(&value)?;
        if value == "localhost" || value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Error::invalid(
                "a private name is neither a number nor localhost",
            ));
        }
        Ok(Self(value))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ServicePort {
    pub service: DnsLabel,

    pub port: NonZeroU16,
}

capsid_core::text_serde!(ServicePort);

impl FromStr for ServicePort {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, port) = value
            .split_once(':')
            .ok_or_else(|| Error::invalid("expected private service NAME:PORT"))?;
        let invalid = || Error::invalid("a private TCP port is 1 to 65535");
        // `parse` takes a leading plus sign.
        if port.starts_with('+') {
            return Err(invalid());
        }
        Ok(Self {
            service: name.parse()?,
            port: port.parse().map_err(|error| invalid().with_source(error))?,
        })
    }
}

impl fmt::Display for ServicePort {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.service, self.port)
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

// Who may call a backend: the replicas of a workload, or one instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Replica {
    Workload(Name),

    Instance(Name),
}

// A caller as rules name it: `workload/NAME` or `instance/NAME` in the
// network's project, or either behind the path of a project below that imports
// the service, such as `acme/shop/workload/web`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Caller {
    pub project: Option<String>,

    pub replica: Replica,
}

capsid_core::text_serde!(Caller);

impl FromStr for Caller {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let mut parts = value.rsplitn(3, '/');
        let replica = match (parts.next(), parts.next()) {
            (Some(name), Some("workload")) => Replica::Workload(name.parse()?),
            (Some(name), Some("instance")) => Replica::Instance(name.parse()?),
            _ => {
                return Err(Error::invalid(
                    "a private caller is workload/NAME or instance/NAME, with its project's path in front if that is another",
                ));
            }
        };
        let project = parts.next();
        if let Some(path) = project {
            path_names(path)?;
        }
        Ok(Self {
            project: project.map(str::to_owned),
            replica,
        })
    }
}

impl fmt::Display for Caller {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(project) = &self.project {
            write!(formatter, "{project}/")?;
        }

        match &self.replica {
            Replica::Workload(name) => write!(formatter, "workload/{name}"),
            Replica::Instance(name) => write!(formatter, "instance/{name}"),
        }
    }
}

// The network of a launch: its ID, or its name in the launch's project, which
// the controller replaces with the ID when it accepts the launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetworkTarget {
    Id(NetworkId),

    Name(DnsLabel),
}

capsid_core::text_serde!(NetworkTarget);

impl FromStr for NetworkTarget {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.parse() {
            Ok(id) => Ok(Self::Id(id)),
            Err(_) => Ok(Self::Name(value.parse()?)),
        }
    }
}

impl fmt::Display for NetworkTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(id) => id.fmt(formatter),
            Self::Name(name) => name.fmt(formatter),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AttachmentBy{N}"))]
#[serde(deny_unknown_fields)]
pub struct Attachment<N = NetworkId> {
    pub network: N,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provide: Vec<ServicePort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<ServicePort>,

    // The callers the provided services admit; none admits every caller that
    // allows them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub callers: Vec<Caller>,

    // The requests the provided ports admit; a port without rules passes any
    // TCP stream.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub http: Vec<HttpRule>,
}

impl From<Attachment> for Attachment<NetworkTarget> {
    fn from(attachment: Attachment) -> Self {
        Self {
            network: NetworkTarget::Id(attachment.network),
            provide: attachment.provide,
            allow: attachment.allow,
            callers: attachment.callers,
            http: attachment.http,
        }
    }
}

impl TryFrom<Attachment<NetworkTarget>> for Attachment {
    type Error = Error;

    fn try_from(attachment: Attachment<NetworkTarget>) -> Result<Self> {
        let NetworkTarget::Id(network) = attachment.network else {
            return Err(Error::internal(format!(
                "private network {} was not resolved to its ID",
                attachment.network
            )));
        };
        Ok(Self {
            network,
            provide: attachment.provide,
            allow: attachment.allow,
            callers: attachment.callers,
            http: attachment.http,
        })
    }
}

impl Attachment {
    // The rules of the provided `port`.
    pub fn rules(&self, port: &ServicePort) -> Vec<HttpRule> {
        self.http
            .iter()
            .filter(|rule| rule.service == *port)
            .cloned()
            .collect()
    }

    pub fn admits(&self, identity: &Identity) -> bool {
        self.callers.is_empty() || self.callers.iter().any(|caller| identity.is(caller))
    }
}

impl<N> Validate for Attachment<N> {
    fn validate(&self) -> Result<()> {
        if self.provide.len() > MAX_PORTS
            || self.allow.len() > MAX_PORTS
            || self.callers.len() > MAX_CALLERS
        {
            return Err(Error::invalid(format!(
                "a private attachment has at most {MAX_PORTS} provided ports, {MAX_PORTS} access rules, and {MAX_CALLERS} callers"
            )));
        }

        if !self.callers.is_empty() && self.provide.is_empty() {
            return Err(Error::invalid(
                "private callers apply only to an attachment that provides a service",
            ));
        }

        if self.callers.iter().any(|caller| caller.project.is_some()) {
            return Err(Error::invalid(
                "private callers are of the network's own project; whoever imports a shared service may call it, and only its HTTP rules tell importers apart",
            ));
        }

        let mut seen = BTreeSet::new();
        if self.callers.iter().any(|caller| !seen.insert(caller)) {
            return Err(Error::invalid("duplicate private caller"));
        }

        if self.http.len() > MAX_HTTP_RULES {
            return Err(Error::invalid(format!(
                "a private attachment has at most {MAX_HTTP_RULES} HTTP rules"
            )));
        }

        for rule in &self.http {
            if !self.provide.contains(&rule.service) {
                return Err(Error::invalid(format!(
                    "HTTP rule for {} names a service port the attachment does not provide",
                    rule.service
                )));
            }

            rule.validate()?;
        }

        ServicePort::validate_distinct(&self.provide)?;
        ServicePort::validate_distinct(&self.allow)
    }
}

pub(crate) const MAX_SERVICES: usize = 64;

pub(crate) const MAX_IMPORTS: usize = 16;

pub(crate) const MAX_NETWORKS: u64 = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NetworkSpec {
    pub name: DnsLabel,

    pub services: Vec<ServicePort>,

    // The ledger whose claim a service's `holder.SERVICE` name follows: it
    // reaches only the replica whose attempt holds the claim.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub holders: BTreeMap<DnsLabel, Name>,

    // The address a service keeps, such as that of the network a fork's
    // network copies, so the copy's guests reach the same addresses.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub addresses: BTreeMap<DnsLabel, Ipv4Addr>,

    // Services that networks above share with this project's subtree, each
    // under its own name, with this network's addresses.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub imports: Vec<Import>,
}

// A service of a network above, `NETWORK/SERVICE`, which a network below
// imports under the service's name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Import {
    pub network: DnsLabel,

    pub service: DnsLabel,
}

capsid_core::text_serde!(Import);

impl FromStr for Import {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (network, service) = value
            .split_once('/')
            .ok_or_else(|| Error::invalid("expected an imported service as NETWORK/SERVICE"))?;
        Ok(Self {
            network: network.parse()?,
            service: service.parse()?,
        })
    }
}

impl fmt::Display for Import {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.network, self.service)
    }
}

impl NetworkSpec {
    // A network with `network`'s services at the same addresses. Holder
    // names stay behind, since the copy's replicas don't hold the source's
    // ledgers.
    pub fn like(name: DnsLabel, network: &Network) -> Self {
        let mut spec = Self {
            name,
            services: Vec::new(),
            holders: BTreeMap::new(),
            addresses: BTreeMap::new(),
            imports: Vec::new(),
        };
        for service in &network.services {
            spec.addresses.insert(service.name.clone(), service.address);
            if let Some(source) = &service.source {
                spec.imports.push(source.import.clone());
                continue;
            }

            spec.services
                .extend(service.ports.iter().map(|port| ServicePort {
                    service: service.name.clone(),
                    port: *port,
                }));
        }
        spec
    }

    fn declares(&self, service: &DnsLabel) -> bool {
        self.services.iter().any(|port| port.service == *service)
    }

    fn check_imports(&self) -> Result<()> {
        if self.imports.len() > MAX_IMPORTS {
            return Err(Error::invalid(format!(
                "a private network imports at most {MAX_IMPORTS} services"
            )));
        }

        let mut imported = BTreeSet::new();
        for import in &self.imports {
            if !imported.insert(&import.service) || self.declares(&import.service) {
                return Err(Error::invalid(format!(
                    "service {} is declared more than once in the network",
                    import.service
                )));
            }
        }
        Ok(())
    }

    fn check_holders(&self) -> Result<()> {
        if !self.holders.keys().all(|service| self.declares(service)) {
            return Err(Error::invalid(
                "a holder name needs a service the network declares",
            ));
        }
        Ok(())
    }

    fn check_addresses(&self) -> Result<()> {
        let mut taken = BTreeSet::new();
        for (service, address) in &self.addresses {
            if !self.declares(service)
                && !self.imports.iter().any(|import| import.service == *service)
            {
                return Err(Error::invalid(
                    "a service address needs a service the network declares or imports",
                ));
            }

            address::check_service(*address)?;
            if !taken.insert(*address) {
                return Err(Error::invalid("service addresses must be distinct"));
            }
        }
        Ok(())
    }
}

impl Validate for NetworkSpec {
    fn validate(&self) -> Result<()> {
        if self.services.is_empty() && self.imports.is_empty() {
            return Err(Error::invalid(
                "a private network declares or imports a service",
            ));
        }

        if self.services.len() > MAX_SERVICES {
            return Err(Error::invalid(format!(
                "a private network declares at most {MAX_SERVICES} service ports"
            )));
        }

        ServicePort::validate_distinct(&self.services)?;
        self.check_imports()?;
        self.check_holders()?;
        self.check_addresses()
    }
}

// A service's holder name, `SERVICE=LEDGER` on the command line: `kv=kv`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderName {
    pub service: DnsLabel,

    pub ledger: Name,
}

impl FromStr for HolderName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (service, ledger) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid("expected a holder name as SERVICE=LEDGER"))?;
        Ok(Self {
            service: service.parse()?,
            ledger: ledger.parse()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Service {
    pub id: ServiceId,

    pub name: DnsLabel,

    pub address: Ipv4Addr,

    pub ports: Vec<NonZeroU16>,

    // The ledger whose claim the service's `holder.SERVICE` name follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<LedgerId>,

    // The network above this one imports it from, whose providers serve it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ServiceSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceSource {
    pub network: NetworkId,

    pub import: Import,
}

// A private service as one caller sees it: where it is, and the backends the
// caller may reach. `version` changes whenever anything else here does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceView {
    pub name: DnsLabel,

    pub address: Ipv4Addr,

    // The ports the caller may use.
    pub ports: Vec<NonZeroU16>,

    // How many of the replicas take calls to the service's address.
    pub ready: u16,

    // None is ready, and a call waits until one is.
    #[serde(default, skip_serializing_if = "is_default")]
    pub wakes: bool,

    // Every backend that runs, by ordinal; two have the same one while Capsid
    // replaces a replica.
    pub replicas: Vec<ReplicaView>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<HolderView>,

    pub version: String,
}

// One backend of a service, at an address of its own that lasts as long as its
// instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplicaView {
    // None for an instance that is no replica of a workload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,

    pub address: Ipv4Addr,

    pub state: ReplicaState,

    pub ready: bool,

    // The labels of its node that programs may see.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum ReplicaState {
        // It takes the calls to the service's address and to its number once it
        // is ready.
        Serving = "serving",
        // It will take the place of the one that serves with its number.
        Starting = "starting",
        // Capsid is about to stop it.
        Stopping = "stopping",
    }
}

// The holder name of a service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HolderView {
    pub address: Ipv4Addr,

    // The own address of the ready replica that calls to `address` reach, if
    // one holds the ledger's claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<Ipv4Addr>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Network {
    pub id: NetworkId,

    pub project: ProjectId,

    pub name: DnsLabel,

    pub services: Vec<Service>,

    // The services that networks in the projects below may import.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub shared: BTreeSet<DnsLabel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub network: Network,

    pub members: Vec<Member>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub instance: InstanceId,

    pub name: String,

    pub attempt: AttemptId,

    pub worker: NodeId,

    pub active: bool,

    pub ready: bool,

    pub attachment: Attachment,

    // Of a member that is a replica of a workload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,

    // Of a member that provides a service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Ipv4Addr>,

    pub denial: Option<Denial>,

    pub connections: Vec<ConnectionStatus>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Denial {
        CallerInactive = "caller_inactive",
        NoServicePermission = "no_service_permission",
        NoReadyBackend = "no_ready_backend",
        // Every ready backend lists its callers, and this caller is not one.
        NotACaller = "not_a_caller",
        // Every ready backend has broader egress than this caller.
        BroaderEgress = "broader_egress",
        // The service is imported, and the network above no longer shares it.
        NotShared = "not_shared",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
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

        for port in &attachment.allow {
            self.service(port)?;
        }

        for port in &attachment.provide {
            if self.service(port)?.source.is_some() {
                return Err(Error::invalid(format!(
                    "service {} is imported from a network above, whose members provide it",
                    port.service
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: NetworkSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareRequest {
    pub service: DnsLabel,

    pub shared: bool,
}

pub fn tcp_ports<N>(
    published_ports: &[PublishedPort],
    exposed_ports: &[NonZeroU16],
    attachment: Option<&Attachment<N>>,
) -> Result<BTreeSet<NonZeroU16>> {
    let ports: BTreeSet<_> = published_ports
        .iter()
        .map(|p| p.guest_port)
        .chain(exposed_ports.iter().copied())
        .chain(
            attachment
                .into_iter()
                .flat_map(|a| a.provide.iter().map(|p| p.port)),
        )
        .collect();
    if ports.len() > forwarding::MAX_PORTS {
        return Err(Error::invalid(format!(
            "an instance has at most {} private and published TCP ports together",
            forwarding::MAX_PORTS
        )));
    }
    Ok(ports)
}

pub fn active(instance: &Instance) -> bool {
    instance.desired == DesiredState::Running && instance.observed.runs()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ConnectRequest {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub address: Ipv4Addr,

    pub port: NonZeroU16,
}

#[cfg(test)]
mod tests;
