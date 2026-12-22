mod http;
mod packed;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, iter,
    net::Ipv4Addr,
    num::NonZeroU16,
    str::FromStr,
    time::Duration,
};

use capsid_core::{is_default, named_enum, range, string_newtype};
use capsid_protocol::{
    forwarding,
    name::NameRule,
    network::{PRIVATE_SERVICES, PRIVATE_SERVICES_PREFIX},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, DesiredState, DurableClassId, Instance, InstanceId, LedgerId, Name, NetworkId,
    NodeId, ObservedState, ProjectId, PublishedPort, RequestId, ServiceId, StartupStage, Validate,
    bucket::BlobCopy,
    durable,
    error::{Error, Result},
    fault::{CallFault, ReplicaFault},
    ledger,
    load::Wakes,
    private_network::packed::Packed,
};

pub use self::http::{
    CALLER_HEADER, HttpRequest, HttpRule, Identity, MAX_HTTP_RULES, normalize_path,
};

// How long a call waits for a replica.
pub const HOLD_TIMEOUT: Duration = Duration::from_mins(1);

pub const MAX_PORTS: usize = 16;

pub const MAX_CALLERS: usize = 16;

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

// Who may call a backend, by name in the network's project: the replicas of a
// workload, or one instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Caller {
    Workload(Name),

    Instance(Name),
}

capsid_core::text_serde!(Caller);

impl FromStr for Caller {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.split_once('/') {
            Some(("workload", name)) => Ok(Self::Workload(name.parse()?)),
            Some(("instance", name)) => Ok(Self::Instance(name.parse()?)),
            _ => Err(Error::invalid(
                "a private caller is workload/NAME or instance/NAME",
            )),
        }
    }
}

impl fmt::Display for Caller {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Workload(name) => write!(formatter, "workload/{name}"),
            Self::Instance(name) => write!(formatter, "instance/{name}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    pub network: NetworkId,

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

impl Validate for Attachment {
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

pub const MAX_SERVICES: usize = 64;

pub const MAX_ORDINALS: u16 = 16;

pub const MAX_IMPORTS: usize = 16;

pub const MAX_NETWORKS: u64 = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NetworkSpec {
    pub name: DnsLabel,

    pub services: Vec<ServicePort>,

    // How many ordinal names a service has: `0.db` to `2.db` for `db = 3`,
    // each reaching only the replica with that ordinal.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ordinals: BTreeMap<DnsLabel, u16>,

    // The ledger whose claim a service's `holder.SERVICE` name follows: it
    // reaches only the replica whose attempt holds the claim.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub holders: BTreeMap<DnsLabel, Name>,

    // Addresses a service keeps, such as those of the network a fork's
    // network copies, so the copy's guests reach the same addresses.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub addresses: BTreeMap<DnsLabel, ServiceAddresses>,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceAddresses {
    pub address: Ipv4Addr,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ordinals: Vec<Ipv4Addr>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Ipv4Addr>,
}

// Service addresses are the first and all but the last host of
// `PRIVATE_SERVICES`, each number unique within its network.
pub const SERVICE_ADDRESSES: u32 = 65534;

pub fn service_address(number: u32) -> Option<Ipv4Addr> {
    let [_, _, high, low] = number.to_be_bytes();
    (1..=SERVICE_ADDRESSES).contains(&number).then(|| {
        let [first, second] = PRIVATE_SERVICES_PREFIX;
        Ipv4Addr::new(first, second, high, low)
    })
}

pub fn service_number(address: Ipv4Addr) -> Option<u32> {
    let [first, second, high, low] = address.octets();
    let number = u32::from(u16::from_be_bytes([high, low]));
    ([first, second] == PRIVATE_SERVICES_PREFIX && (1..=SERVICE_ADDRESSES).contains(&number))
        .then_some(number)
}

impl NetworkSpec {
    // A network with `network`'s services at the same addresses. Holder
    // names stay behind, since the copy's replicas don't hold the source's
    // ledgers.
    pub fn like(name: DnsLabel, network: &Network) -> Self {
        let mut spec = Self {
            name,
            services: Vec::new(),
            ordinals: BTreeMap::new(),
            holders: BTreeMap::new(),
            addresses: BTreeMap::new(),
            imports: Vec::new(),
        };
        for service in &network.services {
            spec.addresses.insert(
                service.name.clone(),
                ServiceAddresses {
                    address: service.address,
                    ordinals: service.ordinals.clone(),
                    holder: None,
                },
            );
            if let Some(source) = &service.source {
                spec.imports.push(source.import.clone());
                continue;
            }

            spec.services
                .extend(service.ports.iter().map(|port| ServicePort {
                    service: service.name.clone(),
                    port: *port,
                }));
            if let Ok(count) = u16::try_from(service.ordinals.len())
                && count > 0
            {
                spec.ordinals.insert(service.name.clone(), count);
            }
        }
        spec
    }
}

impl Validate for NetworkSpec {
    fn validate(&self) -> Result<()> {
        if self.services.is_empty() && self.imports.is_empty() || self.services.len() > MAX_SERVICES
        {
            return Err(Error::invalid(
                "private network requires between 1 and 64 service ports, or an imported service",
            ));
        }

        if self.imports.len() > MAX_IMPORTS {
            return Err(Error::invalid(format!(
                "a private network imports at most {MAX_IMPORTS} services"
            )));
        }

        let mut imported = BTreeSet::new();
        for import in &self.imports {
            if !imported.insert(&import.service)
                || self
                    .services
                    .iter()
                    .any(|port| port.service == import.service)
            {
                return Err(Error::invalid(format!(
                    "service {} is declared more than once in the network",
                    import.service
                )));
            }
        }

        for (service, count) in &self.ordinals {
            if !self.services.iter().any(|port| port.service == *service) {
                return Err(Error::invalid(
                    "ordinal names need a service the network declares",
                ));
            }

            range::check("ordinal name count", *count, 1..=MAX_ORDINALS)?;
        }

        if self
            .holders
            .keys()
            .any(|service| !self.services.iter().any(|port| port.service == *service))
        {
            return Err(Error::invalid(
                "a holder name needs a service the network declares",
            ));
        }

        let mut taken = BTreeSet::new();
        for (service, addresses) in &self.addresses {
            let declared = self.services.iter().any(|port| port.service == *service);
            if !declared && !imported.contains(service) {
                return Err(Error::invalid(
                    "service addresses need a service the network declares or imports",
                ));
            }

            // An imported service's ordinal names are its source's, which
            // the network's creation checks.
            let count = self.ordinals.get(service).copied().unwrap_or(0);
            if declared && addresses.ordinals.len() != usize::from(count) {
                return Err(Error::invalid(
                    "a service's ordinal addresses must match its ordinal name count",
                ));
            }

            if declared && addresses.holder.is_some() != self.holders.contains_key(service) {
                return Err(Error::invalid(
                    "a service has a holder address only when it has a holder name",
                ));
            }

            for address in iter::once(&addresses.address)
                .chain(&addresses.ordinals)
                .chain(&addresses.holder)
            {
                if service_number(*address).is_none() {
                    return Err(Error::invalid(format!(
                        "service addresses are hosts of {PRIVATE_SERVICES}"
                    )));
                }

                if !taken.insert(*address) {
                    return Err(Error::invalid("service addresses must be distinct"));
                }
            }
        }
        ServicePort::validate_distinct(&self.services)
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

// A service's ordinal names, `SERVICE=COUNT` on the command line: `db=3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrdinalNames {
    pub service: DnsLabel,

    pub count: u16,
}

impl FromStr for OrdinalNames {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (service, count) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid("expected ordinal names as SERVICE=COUNT"))?;
        Ok(Self {
            service: service.parse()?,
            count: count.parse().map_err(|error| {
                Error::invalid("the ordinal name count is a number").with_source(error)
            })?,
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

    // The address of each ordinal name, by ordinal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ordinals: Vec<Ipv4Addr>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<ServiceHolder>,

    // The network above this one imports it from, whose providers serve it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ServiceSource>,
}

// The address of a service's `holder.SERVICE` name, and the ledger whose
// claim it follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceHolder {
    pub address: Ipv4Addr,

    pub ledger: LedgerId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceSource {
    pub network: NetworkId,

    pub import: Import,
}

// A private service as one caller sees it: where it is, and how many of the
// backends it may reach are ready, without naming them. `version` changes
// whenever that ready set does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceView {
    pub name: DnsLabel,

    pub address: Ipv4Addr,

    // The ports the caller may use.
    pub ports: Vec<NonZeroU16>,

    pub ready: u16,

    // None is ready, and a call waits until one is.
    #[serde(default, skip_serializing_if = "is_default")]
    pub wakes: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ordinals: Vec<OrdinalView>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<HolderView>,

    pub version: String,
}

// A service's holder name: its address, and the ordinal of the ready replica
// that holds the ledger's claim, if one does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HolderView {
    pub address: Ipv4Addr,

    pub ready: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OrdinalView {
    pub ordinal: u16,

    pub address: Ipv4Addr,

    pub ready: bool,
}

// Which of a service's names an address is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Addressed {
    // Any ready backend.
    Service,

    // Only the replica with this ordinal.
    Ordinal(u16),

    // Only the replica whose attempt holds this ledger's claim.
    Holder(LedgerId),
}

impl Service {
    pub fn addressed(&self, address: Ipv4Addr) -> Option<Addressed> {
        if address == self.address {
            return Some(Addressed::Service);
        }

        self.addresses()
            .find(|(named, _)| *named == address)
            .map(|(_, addressed)| addressed)
    }

    // The service's addresses with what each reaches.
    pub fn addresses(&self) -> impl Iterator<Item = (Ipv4Addr, Addressed)> + '_ {
        iter::once((self.address, Addressed::Service))
            .chain(
                (0u16..)
                    .zip(&self.ordinals)
                    .map(|(ordinal, address)| (*address, Addressed::Ordinal(ordinal))),
            )
            .chain(
                self.holder
                    .map(|holder| (holder.address, Addressed::Holder(holder.ledger))),
            )
    }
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
pub struct Inspection {
    pub network: Network,

    pub members: Vec<Member>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Member {
    pub instance: InstanceId,

    pub name: String,

    pub attempt: AttemptId,

    pub worker: NodeId,

    pub active: bool,

    pub ready: bool,

    pub attachment: Attachment,

    // The ordinal of a member that is a workload's serving replica, which
    // the service's ordinal names reach.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,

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

pub fn tcp_ports(
    published_ports: &[PublishedPort],
    exposed_ports: &[NonZeroU16],
    attachment: Option<&Attachment>,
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ConnectRequest {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub address: Ipv4Addr,

    pub port: NonZeroU16,
}

// One attempt of an instance on a worker, as a route names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub node: NodeId,
}

// A caller's way to one service port, with the backends it may use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallRoute {
    pub caller: Endpoint,

    pub address: Ipv4Addr,

    pub port: NonZeroU16,

    pub service: ServiceId,

    pub backends: Vec<Endpoint>,

    pub canary: Option<Canary>,

    // What a call that finds no backend waits for.
    pub wakes: Option<Wakes>,
}

// The backends on an update's new revision, and the share of connections
// they take until the update is promoted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Canary {
    pub percent: u8,

    pub backends: BTreeSet<InstanceId>,
}

// A backend's service port, with the callers it admits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeRoute {
    pub backend: Endpoint,

    pub service: ServiceId,

    pub port: NonZeroU16,

    pub callers: Vec<Endpoint>,

    // The port's HTTP rules, and who each caller is, as the rules and the
    // `capsid-caller` header name it.
    pub http: Vec<HttpRule>,

    pub identities: BTreeMap<InstanceId, Identity>,
}

named_enum! {
    // How the replicas of a shard fence writers that no longer hold what they
    // write.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Fencing {
        // A script class: the shard's owner writes every object of the shard,
        // and the shard's generation fences an old owner.
        #[default]
        Shard = "shard",
        // An image class: the sandbox of each key writes its own object, and
        // the key's generation fences an old sandbox of that key. The shard's
        // generation changes only with its replicas, and its first replica
        // copies it to new ones.
        Key = "key",
    }
}

// One shard of a durable class with storage that a worker owns, keeps a
// replica of, or writes to for a sandbox that runs there: who may commit to
// it and read from it, and at which generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DurableRoute {
    pub class: DurableClassId,

    pub project: ProjectId,

    pub shard: u16,

    // The class's shard count, which picks a key's shard.
    pub shards: u16,

    pub generation: u64,

    // The host attempt that serves the shard; none while the project has no
    // script host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Endpoint>,

    // The workers that keep the shard's storage, the owner's first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replicas: Vec<NodeId>,

    // The replicas a new owner also claims, until the shard is copied to
    // `replicas`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,

    // The most storage one object's database may hold.
    pub storage_mib: u32,

    // The worker keeps none of the shard's storage, and has the route only
    // to send its script hosts' calls to the shard's owner, or the commits
    // of its sandboxes to the replicas.
    #[serde(default, skip_serializing_if = "is_default")]
    pub call_only: bool,

    #[serde(default, skip_serializing_if = "is_default")]
    pub fencing: Fencing,

    // The project's durables hold more than its `durable_mib` quota, so a
    // commit that would grow an object is refused.
    #[serde(default, skip_serializing_if = "is_default")]
    pub storage_full: bool,
}

impl Fencing {
    // The worker that claims a shard at a new generation and copies it to
    // new replicas: the owner's, or for a key-fenced shard its first replica.
    pub fn keeper(self, owner: Option<Endpoint>, replicas: &[NodeId]) -> Option<NodeId> {
        match self {
            Self::Shard => owner.map(|owner| owner.node),
            Self::Key => replicas.first().copied(),
        }
    }
}

impl DurableRoute {
    pub fn keeper(&self) -> Option<NodeId> {
        self.fencing.keeper(self.owner, &self.replicas)
    }
}

// One ledger that a worker sequences, keeps a replica of, or calls for a
// sandbox that binds it: who sequences it at which generation, and the
// limits its sequencer checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerRoute {
    pub ledger: LedgerId,

    pub project: ProjectId,

    pub generation: u64,

    pub sequencer: NodeId,

    // The workers that keep the ledger's entries, the sequencer's first.
    pub replicas: Vec<NodeId>,

    // The replicas before the newest generation, until its sequencer has
    // aligned the new ones.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,

    // The workers with a sandbox that binds the ledger, which the sequencer
    // takes calls from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clients: Vec<NodeId>,

    pub max_bytes: u64,

    pub batch_bytes: u64,

    pub append_rate: u32,

    pub snapshot_bytes: u64,

    pub keep_snapshots: u16,

    // The ledgers of the project, or of a level above it, hold as much as
    // that level's `ledger_mib` quota, so appends and claims are refused.
    #[serde(default, skip_serializing_if = "is_default")]
    pub storage_full: bool,

    // Why a budget that appends draw on is used up, so appends and claims
    // are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spent: Option<String>,

    // The holder of the ledger's claim, as the controller last saw it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<ledger::Holder>,

    // The controller recorded the segment this generation starts and
    // dropped `previous`, so the sequencer serves.
    #[serde(default, skip_serializing_if = "is_default")]
    pub settled: bool,

    // The worker keeps none of the ledger's entries, and has the route only
    // to send its sandboxes' calls to the sequencer.
    #[serde(default, skip_serializing_if = "is_default")]
    pub call_only: bool,

    // The ledger is a fork that the API still copies.
    #[serde(default, skip_serializing_if = "is_default")]
    pub copying: bool,

    // What the sequencer does to sends to some replicas, for faults.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub faults: Vec<ReplicaFault>,
}

impl LedgerRoute {
    pub fn keeps(&self, node: NodeId) -> bool {
        self.replicas.contains(&node) || self.previous.contains(&node)
    }
}

// The sandbox of a durable key that runs on the worker, at the key's
// generation, which its storage and requests check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Seat {
    pub class: DurableClassId,

    pub project: ProjectId,

    pub key: String,

    pub instance: InstanceId,

    pub generation: u64,

    // The key's first generation since it was last removed: what its
    // storage holds from an older generation belongs to the removed key, and
    // reads as nothing.
    pub since: u64,

    // The class port, which requests and alarms reach.
    pub port: NonZeroU16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub serial: bool,

    // The key's shard, when its class keeps storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<u16>,

    // The project's ceilings on one durable.
    pub limits: durable::Limits,
}

// One worker's share of the private service policy, which the controller
// compiles: where its callers may connect, and who may reach its backends.
// Both ends of a connection decide from their own copy. It also carries the
// durable shards the worker owns or keeps.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(into = "Packed", try_from = "Packed")]
pub struct Routes {
    pub calls: Vec<CallRoute>,

    pub serves: Vec<ServeRoute>,

    pub durables: Vec<DurableRoute>,

    // Durable classes with storage that were removed; a worker deletes their
    // storage. A route that disappears is not enough, since a worker may miss
    // routes for a while.
    pub removed_durables: Vec<DurableClassId>,

    // The durable sandboxes that run on the worker.
    pub seats: Vec<Seat>,

    pub ledgers: Vec<LedgerRoute>,

    // The ledgers the worker keeps a replica of that have no sequencer, such
    // as after their sequencer's worker was forgotten. They have no route,
    // and the worker keeps their entries until they get one.
    pub held_ledgers: Vec<LedgerId>,

    // The sandboxes on the worker that sleep, whose published ports it holds
    // until they wake.
    pub sleepers: Vec<Sleeper>,

    // The faults that partition or delay calls to or from its instances.
    pub faults: Vec<CallFault>,

    // The blobs of buckets the worker is to copy.
    pub blob_copies: Vec<BlobCopy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Sleeper {
    pub instance: InstanceId,

    // The ports of one that fell asleep on another worker, of which this
    // worker knows nothing until it wakes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub arrived: Vec<PublishedPort>,
}

impl Routes {
    pub fn durable(&self, class: DurableClassId, shard: u16) -> Option<&DurableRoute> {
        self.durables
            .iter()
            .find(|route| route.class == class && route.shard == shard)
    }

    pub fn call(&self, request: &ConnectRequest) -> Option<&CallRoute> {
        self.calls.iter().find(|route| {
            route.caller.instance == request.instance
                && route.caller.attempt == request.attempt
                && route.address == request.address
                && route.port == request.port
        })
    }

    pub fn serve(
        &self,
        backend: InstanceId,
        attempt: AttemptId,
        service: ServiceId,
        port: NonZeroU16,
    ) -> Option<&ServeRoute> {
        self.serves.iter().find(|route| {
            route.backend.instance == backend
                && route.backend.attempt == attempt
                && route.service == service
                && route.port == port
        })
    }
}

#[cfg(test)]
mod tests;
