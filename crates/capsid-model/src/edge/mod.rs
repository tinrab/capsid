pub mod addresses;
pub mod calls;
pub mod links;
pub mod passes;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::{NonZeroU16, NonZeroU32},
    str::FromStr,
    time::Duration,
};

use capsid_core::{
    is_default, named_enum, range,
    silence::MAX_SILENCE_MS,
    units::{DAY_MS, HOUR_MS, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    ApiKeyId, DurableClassId, FunctionId, InstanceId, LinkId, Name, NodeId, PassId, ProjectId,
    ReporterId, RequestId, RouteId, Validate,
    certificate::CertificateState,
    durable::HEADER_PREFIX as DURABLE_HEADER_PREFIX,
    error::{Error, Result},
    identity::Jwks,
    load::Wakes,
    metrics::Times,
    private_network::{Canary, Endpoint},
    time::UnixMillis,
};

// Across every project.
pub(crate) const MAX_ROUTES: u64 = 4096;

pub(crate) const MAX_API_KEYS: u64 = 16_384;

// Sets a key apart from an API token and from an identity token.
pub const KEY_PREFIX: &str = "csk_";

// What the host of a route ends in if nothing else is said. Clients send such
// names to their own machine.
pub const LOCAL_DOMAIN: &str = "localhost";

pub const HTTPS_PORT: u16 = 443;

const HTTP_PORT: u16 = 80;

const MAX_HOST_BYTES: usize = 253;

const MAX_LABEL_BYTES: usize = 63;

const MAX_PATH_BYTES: usize = 256;

const MAX_HEADER_BYTES: usize = 64;

const MAX_KEY_ROUTES: usize = 64;

const MAX_WAITING: u32 = 1024;

const MAX_CONCURRENCY: u32 = 1024;

const MAX_BODY_MIB: u32 = 1024;

const MAX_REQUESTS_PER_MINUTE: u32 = 1_000_000;

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Access {
        // An API key of the project, or the identity token of a sandbox in it.
        #[default]
        Key = "key",
        // As `key`, or the pass of a person who holds `route.act`.
        People = "people",
        Public = "public",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    Service {
        service: Name,
        port: NonZeroU16,
    },

    // A port of one sandbox, declared or not.
    Sandbox {
        sandbox: Name,

        port: NonZeroU16,
    },

    // The screens of the project's sandboxes, each below the route's path at
    // the sandbox's name.
    Screens,

    Function {
        function: Name,
    },

    // A script of the project, through the project's script host.
    Script {
        script: Name,
    },

    // The objects of a script durable class, by the key in the first path
    // segment below the route's path, or in `key_header`.
    Durable {
        durable: Name,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        key_header: Option<String>,
    },

    // The cluster's API, at the leading controller. The API checks each
    // request itself, so the route is public.
    Api,
}

impl fmt::Display for Target {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Service { service, port } => write!(formatter, "service/{service}:{port}"),
            Self::Sandbox { sandbox, port } => write!(formatter, "sandbox/{sandbox}:{port}"),
            Self::Screens => formatter.write_str("screens"),
            Self::Function { function } => write!(formatter, "function/{function}"),
            Self::Script { script } => write!(formatter, "script/{script}"),
            Self::Durable { durable, .. } => write!(formatter, "durable/{durable}"),
            Self::Api => formatter.write_str("api"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    // For each replica, counted by its worker, so that it holds with several
    // edges.
    pub max_concurrency: u32,

    // At each edge.
    pub max_waiting: u32,

    pub wait_timeout_ms: u64,

    // How long either side may be silent.
    pub idle_timeout_ms: u64,

    // For the whole request, if it has a limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,

    pub body_mib: u32,
}

impl Limits {
    pub fn wait_timeout(&self) -> Duration {
        Duration::from_millis(self.wait_timeout_ms)
    }

    pub fn idle_timeout(&self) -> Duration {
        Duration::from_millis(self.idle_timeout_ms)
    }

    pub fn request_timeout(&self) -> Option<Duration> {
        self.request_timeout_ms.map(Duration::from_millis)
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_concurrency: 64,
            max_waiting: 128,
            wait_timeout_ms: 5 * MINUTE_MS,
            idle_timeout_ms: 5 * MINUTE_MS,
            request_timeout_ms: None,
            body_mib: 32,
        }
    }
}

impl Validate for Limits {
    fn validate(&self) -> Result<()> {
        range::check("max_concurrency", self.max_concurrency, 1..=MAX_CONCURRENCY)?;
        range::check("max_waiting", self.max_waiting, 0..=MAX_WAITING)?;
        range::check("wait_timeout_ms", self.wait_timeout_ms, SECOND_MS..=HOUR_MS)?;
        range::check(
            "idle_timeout_ms",
            self.idle_timeout_ms,
            SECOND_MS..=MAX_SILENCE_MS,
        )?;
        if let Some(timeout) = self.request_timeout_ms {
            range::check("request_timeout_ms", timeout, SECOND_MS..=DAY_MS)?;
        }

        range::check("body_mib", self.body_mib, 1..=MAX_BODY_MIB)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RouteSpec {
    // Without one, the route gets its name below the project's domain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,

    #[serde(default = "default_path")]
    pub path: String,

    pub target: Target,

    #[serde(default, skip_serializing_if = "is_default")]
    pub access: Access,

    // Requests with the same value of this header go to the same replica
    // while it has room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sticky_header: Option<String>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub limits: Limits,
}

fn default_path() -> String {
    "/".to_owned()
}

impl Validate for RouteSpec {
    fn validate(&self) -> Result<()> {
        if let Some(host) = &self.host {
            validate_host(host)?;
        }

        validate_path(&self.path)?;
        if self.target == Target::Api
            && (self.access != Access::Public || self.path != "/" || self.sticky_header.is_some())
        {
            return Err(Error::invalid(
                "a route to the API is public, has the path /, and no sticky header; the API checks each request itself",
            ));
        }

        if self.target == Target::Screens && self.access == Access::Public {
            return Err(Error::invalid(
                "whoever sees a screen controls its sandbox, so a route to screens has the access people or key",
            ));
        }

        if let Some(header) = &self.sticky_header {
            validate_header("sticky_header", header, "x-conversation")?;
        }

        if let Target::Durable {
            key_header: Some(header),
            ..
        } = &self.target
        {
            validate_header("key_header", header, "x-room")?;
            if header.starts_with(DURABLE_HEADER_PREFIX) {
                return Err(Error::invalid(format!(
                    "key_header can't be a header that starts with {DURABLE_HEADER_PREFIX}"
                )));
            }
        }
        self.limits.validate()
    }
}

fn validate_header(field: &str, header: &str, example: &str) -> Result<()> {
    if header.is_empty()
        || header.len() > MAX_HEADER_BYTES
        || !header
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(Error::invalid(format!(
            "{field} is a header name in lowercase, such as {example}"
        )));
    }
    Ok(())
}

// Lowercase, without a port or a final dot, so that comparing text is enough.
pub fn validate_host(host: &str) -> Result<()> {
    let label = |label: &str| {
        !label.is_empty()
            && label.len() <= MAX_LABEL_BYTES
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    };
    if host.len() > MAX_HOST_BYTES || !host.contains('.') || !host.split('.').all(label) {
        return Err(Error::invalid(
            "a host is a full domain name in lowercase, such as chat.acme.example",
        ));
    }
    Ok(())
}

fn validate_path(path: &str) -> Result<()> {
    let segment = |segment: &str| {
        !matches!(segment, "" | "." | "..")
            && segment
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    };
    let valid = path == "/"
        || path.len() <= MAX_PATH_BYTES
            && path
                .strip_prefix('/')
                .is_some_and(|rest| rest.split('/').all(segment));
    if !valid {
        return Err(Error::invalid(
            "a route's path starts with / and doesn't end with it, such as /v1",
        ));
    }
    Ok(())
}

// The host names that a project may give to its routes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Hosts {
    #[default]
    None,

    Any,

    // This domain and the names below it.
    Below(String),
}

capsid_core::text_serde!(Hosts);

impl Hosts {
    // What both allow. A level can take a domain below its parent's, and no
    // other.
    pub fn narrow(&self, child: &Self) -> Self {
        match (self, child) {
            (Self::None, _) | (_, Self::None) => Self::None,
            (Self::Any, hosts) | (hosts, Self::Any) => hosts.clone(),
            (Self::Below(parent), Self::Below(domain)) if within(domain, parent) => child.clone(),
            (Self::Below(parent), Self::Below(domain)) if within(parent, domain) => self.clone(),
            (Self::Below(_), Self::Below(_)) => Self::None,
        }
    }

    pub fn allow(&self, host: &str) -> bool {
        match self {
            Self::None => false,
            Self::Any => true,
            Self::Below(domain) => within(host, domain),
        }
    }
}

impl fmt::Display for Hosts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::None => "none",
            Self::Any => "any",
            Self::Below(domain) => domain,
        })
    }
}

impl FromStr for Hosts {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "none" => Ok(Self::None),
            "any" => Ok(Self::Any),
            domain => {
                validate_host(domain)?;
                Ok(Self::Below(domain.to_owned()))
            }
        }
    }
}

// Whether `host` is `domain` or a name below it.
pub fn within(host: &str, domain: &str) -> bool {
    host.strip_suffix(domain)
        .is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
}

// Whether a route for `prefix` takes `path`: /v1 takes /v1 and /v1/models, and
// not /v10.
pub fn covers(prefix: &str, path: &str) -> bool {
    prefix == "/"
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub id: RouteId,

    pub project: ProjectId,

    pub name: Name,

    // The one it asked for, or the one it got.
    pub host: String,

    // Where clients find it, in answers while an edge runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,

    // The state of the host's ACME certificate, in answers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate: Option<CertificateState>,

    pub spec: RouteSpec,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutRouteRequest {
    pub spec: RouteSpec,
}

// Lets its holder call routes of one project. It opens nothing else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ApiKey {
    pub id: ApiKeyId,

    pub project: ProjectId,

    pub name: Name,

    #[serde(flatten)]
    pub grant: KeyGrant,

    pub created_at: UnixMillis,
}

// no-slop-allow: require-deny-unknown-fields -- `#[serde(flatten)]` embeds it in the types of an API key
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct KeyGrant {
    // Every route of the project if it names none.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub routes: BTreeSet<Name>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,

    // Counted by each edge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<NonZeroU32>,
}

impl KeyGrant {
    pub fn usable(&self, now: UnixMillis) -> bool {
        self.expires_at.is_none_or(|expires| now < expires)
    }

    pub fn opens(&self, route: &Name) -> bool {
        self.routes.is_empty() || self.routes.contains(route)
    }
}

impl Validate for KeyGrant {
    fn validate(&self) -> Result<()> {
        if self.routes.len() > MAX_KEY_ROUTES {
            return Err(Error::invalid(format!(
                "a key names at most {MAX_KEY_ROUTES} routes"
            )));
        }

        if let Some(rate) = self.requests_per_minute {
            range::check(
                "requests_per_minute",
                rate.get(),
                1..=MAX_REQUESTS_PER_MINUTE,
            )?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CreateKeyRequest {
    pub request_id: RequestId,

    pub name: Name,

    #[serde(flatten)]
    pub grant: KeyGrant,
}

// The only answer that has the secret.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreatedKey {
    pub key: ApiKey,

    pub secret: String,
}

// How clients reach an edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Entrance {
    pub port: u16,

    pub secure: bool,
}

impl Entrance {
    pub fn url(self, host: &str, path: &str) -> String {
        let (scheme, usual) = if self.secure {
            ("https", HTTPS_PORT)
        } else {
            ("http", HTTP_PORT)
        };
        let port = if self.port == usual {
            String::new()
        } else {
            format!(":{}", self.port)
        };
        format!("{scheme}://{host}{port}{}", path.trim_end_matches('/'))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AllowEdge {
    pub node: NodeId,

    pub allowed: bool,
}

// What requests through a route used, for the project's account.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Used {
    pub requests: u64,

    // Of bodies, in both directions.
    pub bytes: u64,
}

// How a route's requests ended, also those that the edge refused.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Answers {
    pub statuses: BTreeMap<u16, u64>,

    // From the request's headers to the end of the response.
    pub times: Times,
}

// One batch of what an edge carried. The leader counts each once, so the edge
// repeats a batch until it is acknowledged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Traffic {
    // A new one each time the edge starts.
    pub edge: ReporterId,

    pub sequence: u64,

    pub routes: BTreeMap<RouteId, Used>,

    pub answers: BTreeMap<RouteId, Answers>,
}

// What an edge serves, which its worker keeps on disk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Table {
    pub routes: Vec<TableRoute>,

    // By the SHA-256 digest of the secret.
    pub keys: BTreeMap<String, TableKey>,

    // What signs the identity tokens of sandboxes, the passes of people, and
    // links.
    pub identity: Jwks,

    // The passes that no longer let anyone in, though their time isn't up.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub withdrawn: BTreeSet<PassId>,

    // The same for links.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub withdrawn_links: BTreeSet<LinkId>,

    // The SHA-256 digest of the chain of each host's ACME certificate, which
    // edges fetch from the leader.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub certificates: BTreeMap<String, String>,
}

impl Table {
    // The route with the longest path for a request. `host` is in lowercase and
    // has no port.
    pub fn find(&self, host: &str, path: &str) -> Option<&TableRoute> {
        self.routes
            .iter()
            .filter(|route| route.host == host && covers(&route.path, path))
            .max_by_key(|route| route.path.len())
    }

    // Whether people can enter `host` with a ticket.
    pub fn admits_people(&self, host: &str) -> bool {
        self.routes
            .iter()
            .any(|route| route.host == host && route.access == Access::People)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TableRoute {
    pub id: RouteId,

    pub project: ProjectId,

    pub name: Name,

    pub host: String,

    pub path: String,

    pub access: Access,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sticky_header: Option<String>,

    pub limits: Limits,

    // The project has used up a budget for requests.
    #[serde(default, skip_serializing_if = "is_default")]
    pub spent: bool,

    pub to: Destination,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Destination {
    // Of a service, or the one sandbox that the route names.
    Replicas {
        replicas: Replicas,

        // The script that requests reach, when the service is the project's
        // script host; the edge names it in the script header.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        script: Option<Name>,
    },

    // The screens of the project's sandboxes, by the sandbox's name.
    Screens {
        sandboxes: BTreeMap<Name, Shown>,
    },

    Function {
        function: FunctionId,
    },

    // The shards of a script durable class, each with its owner, so that the
    // edge sends a request to the owner of its key's shard.
    Durable {
        class: DurableClassId,

        name: Name,

        key: KeySource,

        // By index; their number is the class's shard count.
        shards: Vec<ShardRoute>,
    },

    Api,

    // What the route names is gone, or isn't there yet.
    Missing,
}

impl Destination {
    // Everything with a port that requests may reach through it.
    pub fn replicas(&self) -> Vec<&Replicas> {
        match self {
            Self::Replicas { replicas, .. } => vec![replicas],
            Self::Screens { sandboxes } => {
                sandboxes.values().map(|shown| &shown.replicas).collect()
            }
            _ => Vec::new(),
        }
    }

    pub fn replicas_mut(&mut self) -> Vec<&mut Replicas> {
        match self {
            Self::Replicas { replicas, .. } => vec![replicas],
            Self::Screens { sandboxes } => sandboxes
                .values_mut()
                .map(|shown| &mut shown.replicas)
                .collect(),
            _ => Vec::new(),
        }
    }
}

// A sandbox with a screen, which a link names by its ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Shown {
    pub instance: InstanceId,

    pub replicas: Replicas,
}

// What takes requests on one port.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Replicas {
    pub port: NonZeroU16,

    pub backends: Vec<Endpoint>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canary: Option<Canary>,

    // Whether a request that finds none may wait for one, and what it wakes
    // then.
    pub waits: bool,

    pub wakes: Wakes,
}

// Where the edge reads a durable's key from a request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "from", rename_all = "snake_case", deny_unknown_fields)]
pub enum KeySource {
    // The first path segment below the route's path.
    Path,

    Header { header: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardRoute {
    pub generation: u64,

    // None while the project has no script host for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Endpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TableKey {
    pub id: ApiKeyId,

    pub project: ProjectId,

    pub name: Name,

    #[serde(flatten)]
    pub grant: KeyGrant,
}

// A port of a replica that edges may reach, as its worker holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Exposed {
    pub backend: Endpoint,

    pub port: NonZeroU16,

    // The route's author may run commands in the sandbox, so the port needs no
    // declaration.
    #[serde(default, skip_serializing_if = "is_default")]
    pub attached: bool,

    pub max_concurrency: u32,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_domain_holds_only_names_below_it() {
        assert!(within("chat.acme.example", "acme.example"));
        assert!(within("acme.example", "acme.example"));
        assert!(!within("evilacme.example", "acme.example"));
        assert!(!within("example", "acme.example"));
    }

    #[test]
    fn test_a_project_takes_hosts_only_below_its_parents_domain() -> Result {
        let hosts = |value: &str| value.parse::<Hosts>();
        let acme = hosts("acme.example")?;
        assert_eq!(hosts("any")?.narrow(&acme), acme);
        assert_eq!(acme.narrow(&hosts("any")?), acme);
        assert_eq!(
            acme.narrow(&hosts("shop.acme.example")?),
            hosts("shop.acme.example")?
        );
        // A level may have the same profile as its parent.
        assert_eq!(acme.narrow(&hosts("example.com")?), Hosts::None);
        assert_eq!(
            hosts("shop.acme.example")?.narrow(&acme),
            hosts("shop.acme.example")?
        );
        assert_eq!(hosts("none")?.narrow(&hosts("any")?), Hosts::None);
        assert!(acme.allow("chat.acme.example"));
        assert!(!acme.allow("chat.other.example"));
        Ok(())
    }
}
