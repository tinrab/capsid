use std::{fmt, str::FromStr};

use capsid_core::{is_default, named_enum, units::DAY_MS};
use serde::{Deserialize, Serialize};

use crate::{
    ApiKeyId, AuthorityId, InstanceId, NAME, NodeId, OidcId, ProjectId, RequestId, RouteId,
    ScriptId, SessionId, TokenId, Validate, WorkloadId,
    error::{Error, Result},
    time::UnixMillis,
};

const TOKEN_PREFIX: &str = "capsid_";

const SESSION_PREFIX: &str = "capsid_session_";

pub const DEFAULT_TOKEN_TTL_MS: u64 = 90 * DAY_MS;

const MAX_TOKEN_TTL_MS: u64 = 365 * DAY_MS;

pub const MAX_TOKENS: u64 = 4096;

pub const TOKEN_SECRET_BYTES: usize = 32;

named_enum! {
    // The kinds of objects that actions name, and that relationships bind
    // roles on. Some kinds, such as `access` and `activity`, only name actions.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum ObjectKind {
        Cluster = "cluster",
        Project = "project",
        Instance = "instance",
        Workload = "workload",
        JobGroup = "job_group",
        Pool = "pool",
        Function = "function",
        Durable = "durable",
        Script = "script",
        // A project's admission hooks, and the events they record.
        Hook = "hook",
        // The kinds a project declares, which its scripts reconcile.
        Kind = "kind",
        // The objects of those kinds; a grant on a kind reaches its objects in
        // the project it was made in and below.
        Object = "object",
        Volume = "volume",
        Backup = "backup",
        Checkpoint = "checkpoint",
        Image = "image",
        Artifact = "artifact",
        Bundle = "bundle",
        Network = "network",
        Route = "route",
        // Keys for a project's routes, which open nothing in the API.
        ApiKey = "api_key",
        Ledger = "ledger",
        Bucket = "bucket",
        Dataset = "dataset",
        Workspace = "workspace",
        Secret = "secret",
        // A project's KMS keys; `act` uses one.
        Kms = "kms",
        // A project's certificate authorities; `act` issues or signs.
        Ca = "ca",
        Egress = "egress",
        // Faults injected into a project's instances, calls, volumes, and
        // ledgers to test what runs there.
        Fault = "fault",
        Token = "token",
        // A project's or the cluster's OpenID Connect providers.
        Oidc = "oidc",
        // People's sessions from a provider.
        Session = "session",
        Access = "access",
        Role = "role",
        Activity = "activity",
        Usage = "usage",
        Metrics = "metrics",
        // The cluster's profiles, which only the provider reads and writes.
        Profile = "profile",
        // A project's own restriction inside its profile.
        Restriction = "restriction",
    }
}

impl ObjectKind {
    // Kinds a role can be granted on one object of, besides the cluster and
    // a project: each has routes that name one record.
    pub fn grantable(self) -> bool {
        matches!(
            self,
            Self::Cluster
                | Self::Project
                | Self::Instance
                | Self::Workload
                | Self::JobGroup
                | Self::Pool
                | Self::Function
                | Self::Durable
                | Self::Script
                | Self::Kind
                | Self::Object
                | Self::Volume
                | Self::Backup
                | Self::Checkpoint
                | Self::Network
                | Self::Ledger
                | Self::Bucket
                | Self::Dataset
                | Self::Workspace
                | Self::Secret
                | Self::Kms
                | Self::Ca
        )
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Verb {
        Read = "read",
        Write = "write",
        // Application output, such as logs, results, and exec output, which
        // often carries secrets.
        Output = "output",
        // Interactive access into a guest: exec, files, and forwarded TCP.
        Exec = "exec",
        // The commands a workload's manifest declares, calls of a function,
        // claims from a pool, requests to durables, uses of a KMS key,
        // certificates from an authority, pages behind a route for people, and
        // projects created below one, which their creator administers, and
        // nothing else.
        Act = "act",
    }
}

// What a route does, written `kind.verb`, such as `instance.exec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Action {
    pub kind: ObjectKind,

    pub verb: Verb,
}

impl Action {
    pub const fn new(kind: ObjectKind, verb: Verb) -> Self {
        Self { kind, verb }
    }
}

impl fmt::Display for Action {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.kind, self.verb)
    }
}

impl FromStr for Action {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let pattern: ActionPattern = value.parse()?;
        match (pattern.kind, pattern.verb) {
            (Some(kind), Some(verb)) => Ok(Self { kind, verb }),
            _ => Err(Error::invalid(format!(
                "an action names a kind and a verb, such as instance.read: {value}"
            ))),
        }
    }
}

// Actions a role grants: `kind.verb`, `kind.*`, `*.verb`, or `*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub struct ActionPattern {
    pub kind: Option<ObjectKind>,

    pub verb: Option<Verb>,
}

impl ActionPattern {
    pub const ANY: Self = Self {
        kind: None,
        verb: None,
    };

    pub const fn of(kind: ObjectKind) -> Self {
        Self {
            kind: Some(kind),
            verb: None,
        }
    }

    pub const fn exact(kind: ObjectKind, verb: Verb) -> Self {
        Self {
            kind: Some(kind),
            verb: Some(verb),
        }
    }

    pub fn matches(self, action: Action) -> bool {
        self.kind.is_none_or(|kind| kind == action.kind)
            && self.verb.is_none_or(|verb| verb == action.verb)
    }

    // Whether every action `other` matches, this one matches too.
    pub fn covers(self, other: Self) -> bool {
        self.kind.is_none_or(|kind| other.kind == Some(kind))
            && self.verb.is_none_or(|verb| other.verb == Some(verb))
    }
}

impl fmt::Display for ActionPattern {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.kind, self.verb) {
            (None, None) => formatter.write_str("*"),
            (Some(kind), None) => write!(formatter, "{kind}.*"),
            (None, Some(verb)) => write!(formatter, "*.{verb}"),
            (Some(kind), Some(verb)) => write!(formatter, "{kind}.{verb}"),
        }
    }
}

impl FromStr for ActionPattern {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == "*" {
            return Ok(Self::ANY);
        }

        let invalid = || {
            Error::invalid(format!(
                "an action is kind.verb, kind.*, *.verb, or *, such as instance.read: {value}"
            ))
        };
        let (kind, verb) = value.split_once('.').ok_or_else(invalid)?;
        let kind = match kind {
            "*" => None,
            kind => Some(ObjectKind::from_name(kind).ok_or_else(invalid)?),
        };
        let verb = match verb {
            "*" => None,
            verb => Some(Verb::from_name(verb).ok_or_else(invalid)?),
        };
        Ok(Self { kind, verb })
    }
}

impl TryFrom<String> for ActionPattern {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<ActionPattern> for String {
    fn from(pattern: ActionPattern) -> Self {
        pattern.to_string()
    }
}

pub const MAX_ROLES: u64 = 64;

pub const MAX_ROLE_ACTIONS: usize = 64;

// The kinds a project role reaches, each with every verb.
const PROJECT_KINDS: [ObjectKind; 26] = [
    ObjectKind::Instance,
    ObjectKind::Workload,
    ObjectKind::JobGroup,
    ObjectKind::Pool,
    ObjectKind::Function,
    ObjectKind::Durable,
    ObjectKind::Script,
    ObjectKind::Kind,
    ObjectKind::Object,
    ObjectKind::Volume,
    ObjectKind::Backup,
    ObjectKind::Checkpoint,
    ObjectKind::Image,
    ObjectKind::Artifact,
    ObjectKind::Bundle,
    ObjectKind::Network,
    ObjectKind::Route,
    ObjectKind::Ledger,
    ObjectKind::Bucket,
    ObjectKind::Dataset,
    ObjectKind::Workspace,
    ObjectKind::Secret,
    ObjectKind::Kms,
    ObjectKind::Ca,
    ObjectKind::Egress,
    ObjectKind::Fault,
];

// Calls functions and durables, and reads the results of its own calls.
pub const CALLER: &str = "caller";

pub const VIEWER: &str = "viewer";

pub const DEVELOPER: &str = "developer";

pub const MEMBER: &str = "member";

pub const ADMIN: &str = "admin";

pub const OPERATOR: &str = "operator";

pub const CLUSTER_ADMIN: &str = "cluster-admin";

// A named set of actions. A relationship grants a role on an object, and the
// role's actions then apply to the object and everything inside it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Role {
    pub name: String,

    // The project whose subtree may grant it; `None` for the cluster's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<ProjectId>,

    pub actions: Vec<ActionPattern>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub built_in: bool,
}

impl Role {
    pub fn allows(&self, action: Action) -> bool {
        self.actions.iter().any(|pattern| pattern.matches(action))
    }

    // The roles every cluster has; they cannot be changed or removed.
    pub fn built_in() -> Vec<Self> {
        let project_reads = [
            ObjectKind::Project,
            ObjectKind::Usage,
            ObjectKind::Restriction,
            ObjectKind::Hook,
        ]
        .into_iter()
        .map(|kind| ActionPattern::exact(kind, Verb::Read));
        let viewer: Vec<ActionPattern> = project_reads
            .clone()
            .chain(
                PROJECT_KINDS
                    .into_iter()
                    .map(|kind| ActionPattern::exact(kind, Verb::Read)),
            )
            .collect();
        let developer: Vec<ActionPattern> = viewer
            .iter()
            .copied()
            .chain([
                ActionPattern::exact(ObjectKind::Project, Verb::Act),
                ActionPattern::exact(ObjectKind::Route, Verb::Act),
            ])
            .collect();
        let member: Vec<ActionPattern> = project_reads
            .chain(PROJECT_KINDS.into_iter().map(ActionPattern::of))
            .collect();
        let admin: Vec<ActionPattern> = member
            .iter()
            .copied()
            .chain([
                ActionPattern::of(ObjectKind::Token),
                ActionPattern::of(ObjectKind::Oidc),
                ActionPattern::of(ObjectKind::Session),
                ActionPattern::of(ObjectKind::ApiKey),
                ActionPattern::of(ObjectKind::Access),
                ActionPattern::of(ObjectKind::Restriction),
                ActionPattern::of(ObjectKind::Hook),
                ActionPattern::exact(ObjectKind::Activity, Verb::Read),
                // The projects below, and the profiles and roles they use.
                ActionPattern::of(ObjectKind::Project),
                ActionPattern::of(ObjectKind::Profile),
                ActionPattern::of(ObjectKind::Role),
            ])
            .collect();
        let operator = vec![
            ActionPattern::of(ObjectKind::Project),
            ActionPattern::of(ObjectKind::Token),
            ActionPattern::of(ObjectKind::Oidc),
            ActionPattern::of(ObjectKind::Session),
            ActionPattern::of(ObjectKind::Access),
            ActionPattern::exact(ObjectKind::Activity, Verb::Read),
            ActionPattern::exact(ObjectKind::Usage, Verb::Read),
            ActionPattern::exact(ObjectKind::Metrics, Verb::Read),
            ActionPattern::exact(ObjectKind::Role, Verb::Read),
            ActionPattern::of(ObjectKind::Profile),
            ActionPattern::exact(ObjectKind::Restriction, Verb::Read),
            ActionPattern::of(ObjectKind::Hook),
        ];
        let everything = vec![ActionPattern::ANY];
        let caller = vec![
            ActionPattern::exact(ObjectKind::Function, Verb::Act),
            ActionPattern::exact(ObjectKind::Durable, Verb::Act),
        ];
        [
            (CALLER, caller),
            (VIEWER, viewer),
            (DEVELOPER, developer),
            (MEMBER, member),
            (ADMIN, admin),
            (OPERATOR, operator),
            (CLUSTER_ADMIN, everything),
        ]
        .into_iter()
        .map(|(name, actions)| Self {
            name: name.to_owned(),
            owner: None,
            actions,
            built_in: true,
        })
        .collect()
    }

    pub fn get_built_in(name: &str) -> Option<Self> {
        Self::built_in().into_iter().find(|role| role.name == name)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutRoleRequest {
    pub name: String,

    pub actions: Vec<ActionPattern>,
}

impl Validate for PutRoleRequest {
    fn validate(&self) -> Result<()> {
        NAME.validate(&self.name)?;
        if self.actions.is_empty() || self.actions.len() > MAX_ROLE_ACTIONS {
            return Err(Error::invalid(format!(
                "a role grants between 1 and {MAX_ROLE_ACTIONS} actions"
            )));
        }
        Ok(())
    }
}

// One object: the cluster, a project, or a record in a project.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Object {
    pub kind: ObjectKind,

    // The record's ID; a secret's name; empty for the cluster.
    pub id: String,
}

impl Object {
    pub fn cluster() -> Self {
        Self {
            kind: ObjectKind::Cluster,
            id: String::new(),
        }
    }

    pub fn project(project: ProjectId) -> Self {
        Self {
            kind: ObjectKind::Project,
            id: project.to_string(),
        }
    }

    // A selected project, or the cluster when every project is selected.
    pub fn scope(project: Option<ProjectId>) -> Self {
        project.map_or_else(Self::cluster, Self::project)
    }
}

impl fmt::Display for Object {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ObjectKind::Cluster => formatter.write_str("cluster"),
            kind => write!(formatter, "{kind}/{}", self.id),
        }
    }
}

// An object as a caller names it: `cluster`, `project` for the selected
// project, `project/NAME`, or `KIND/NAME` for a record in the selected
// project, where NAME may also be an ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectTarget {
    pub kind: ObjectKind,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl ObjectTarget {
    pub fn cluster() -> Self {
        Self {
            kind: ObjectKind::Cluster,
            name: None,
        }
    }

    pub fn selected_project() -> Self {
        Self {
            kind: ObjectKind::Project,
            name: None,
        }
    }
}

impl fmt::Display for ObjectTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.name {
            Some(name) => write!(formatter, "{}/{name}", self.kind),
            None => write!(formatter, "{}", self.kind),
        }
    }
}

impl FromStr for ObjectTarget {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (kind, name) = match value.split_once('/') {
            Some((kind, name)) => (kind, Some(name.to_owned())),
            None => (value, None),
        };
        let kind: ObjectKind = kind.parse()?;
        if !kind.grantable() {
            let grantable: Vec<&str> = ObjectKind::ALL
                .iter()
                .copied()
                .filter(|kind| kind.grantable())
                .map(ObjectKind::as_str)
                .collect();
            return Err(Error::invalid(format!(
                "roles are granted on one of {}, not on {kind}",
                grantable.join(", ")
            )));
        }

        match (kind, &name) {
            (ObjectKind::Cluster, Some(_)) => Err(Error::invalid("the cluster object has no name")),
            (ObjectKind::Cluster | ObjectKind::Project, _) | (_, Some(_)) => {
                Ok(Self { kind, name })
            }
            (kind, None) => Err(Error::invalid(format!("name the {kind}, as {kind}/NAME"))),
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum SubjectKind {
        Token = "token",
        Script = "script",
        Workload = "workload",
        Ssh = "ssh",
        Person = "person",
        Group = "group",
    }
}

// Who a relationship grants a role to: a token, a script through
// `env.CAPSID`, a workload whose sandboxes call the project API, a principal
// of a project's SSH authority for the SSH gateway, or a person or a group of
// an OpenID Connect provider, through the sessions people sign in for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Subject {
    Token {
        id: TokenId,
    },

    Script {
        id: ScriptId,
    },

    Workload {
        id: WorkloadId,
    },

    Ssh {
        authority: AuthorityId,
        principal: String,
    },

    Person {
        provider: OidcId,
        name: String,
    },

    Group {
        provider: OidcId,
        name: String,
    },
}

impl Subject {
    pub fn kind(&self) -> SubjectKind {
        match self {
            Self::Token { .. } => SubjectKind::Token,
            Self::Script { .. } => SubjectKind::Script,
            Self::Workload { .. } => SubjectKind::Workload,
            Self::Ssh { .. } => SubjectKind::Ssh,
            Self::Person { .. } => SubjectKind::Person,
            Self::Group { .. } => SubjectKind::Group,
        }
    }

    pub fn id(&self) -> String {
        match self {
            Self::Token { id } => id.to_string(),
            Self::Script { id } => id.to_string(),
            Self::Workload { id } => id.to_string(),
            Self::Ssh {
                authority,
                principal,
            } => format!("{authority}/{principal}"),
            Self::Person { provider, name } | Self::Group { provider, name } => {
                format!("{provider}/{name}")
            }
        }
    }
}

impl fmt::Display for Subject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.kind(), self.id())
    }
}

// `object#role@subject`: the subject holds the role's actions on the object
// and on everything inside it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Relationship {
    pub object: Object,

    // The project the object is in, or is; `None` for the cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    // How the object was named when the role was granted, for reading.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_name: Option<String>,

    pub role: String,

    pub subject: Subject,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_name: Option<String>,

    pub created_at: UnixMillis,

    pub created_by: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,
}

impl Relationship {
    pub fn current(&self, now: UnixMillis) -> bool {
        self.expires_at.is_none_or(|expires_at| now < expires_at)
    }
}

// A subject as a caller names it: `token/NAME`, `token/ID`, `script/NAME`,
// `script/ID`, `ssh/AUTHORITY/PRINCIPAL` with the authority by name or ID,
// or `person/PROVIDER/NAME` and `group/PROVIDER/NAME` with the provider by
// name or ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SubjectTarget {
    pub kind: SubjectKind,

    pub name: String,
}

impl fmt::Display for SubjectTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.kind, self.name)
    }
}

impl FromStr for SubjectTarget {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid(format!(
                "a subject is token/NAME, script/NAME, workload/NAME, ssh/AUTHORITY/PRINCIPAL, person/PROVIDER/NAME, or group/PROVIDER/NAME: {value}"
            ))
        };
        let (kind, name) = value.split_once('/').ok_or_else(invalid)?;
        let kind = SubjectKind::from_name(kind).ok_or_else(invalid)?;
        let complete = match kind {
            SubjectKind::Token | SubjectKind::Script | SubjectKind::Workload => !name.is_empty(),
            SubjectKind::Ssh | SubjectKind::Person | SubjectKind::Group => name
                .split_once('/')
                .is_some_and(|(owner, name)| !owner.is_empty() && !name.is_empty()),
        };
        if !complete {
            return Err(invalid());
        }

        Ok(Self {
            kind,
            name: name.to_owned(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GrantRequest {
    pub request_id: RequestId,

    pub role: String,

    pub object: ObjectTarget,

    pub subject: SubjectTarget,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
}

impl Validate for GrantRequest {
    fn validate(&self) -> Result<()> {
        NAME.validate(&self.role)?;
        if self
            .ttl_ms
            .is_some_and(|ttl| ttl == 0 || ttl > MAX_TOKEN_TTL_MS)
        {
            return Err(Error::invalid(
                "a grant lives between 1 millisecond and 365 days",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RevokeRequest {
    pub role: String,

    pub object: ObjectTarget,

    pub subject: SubjectTarget,
}

// The project whose profiles or roles a request reads or writes, by path from
// the caller's own project; the caller's own project, or the cluster for root
// and cluster tokens, when absent.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OwnerQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

// Relationships on one object, or held by one subject.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AccessQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

// A bearer split into its parts: a token's `capsid_<id>_<secret>`, or a
// session's `capsid_session_<id>_<secret>`.
#[derive(Clone, PartialEq, Eq)]
pub enum Bearer {
    Token { id: TokenId, secret: String },

    Session { id: SessionId, secret: String },
}

impl fmt::Debug for Bearer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token { id, .. } => formatter
                .debug_struct("Token")
                .field("id", id)
                .finish_non_exhaustive(),
            Self::Session { id, .. } => formatter
                .debug_struct("Session")
                .field("id", id)
                .finish_non_exhaustive(),
        }
    }
}

impl Bearer {
    pub fn parse(value: &str) -> Result<Self> {
        let invalid = || Error::denied("invalid or expired token");
        if let Some(rest) = value.strip_prefix(SESSION_PREFIX) {
            let (id, secret) = parts(rest).ok_or_else(invalid)?;
            let id = id.parse::<SessionId>().map_err(|_| invalid())?;
            return Ok(Self::Session { id, secret });
        }

        let rest = value.strip_prefix(TOKEN_PREFIX).ok_or_else(invalid)?;
        let (id, secret) = parts(rest).ok_or_else(invalid)?;
        let id = id.parse::<TokenId>().map_err(|_| invalid())?;
        Ok(Self::Token { id, secret })
    }

    pub fn encode(&self) -> String {
        match self {
            Self::Token { id, secret } => format!("{TOKEN_PREFIX}{}_{secret}", id.simple()),
            Self::Session { id, secret } => format!("{SESSION_PREFIX}{}_{secret}", id.simple()),
        }
    }

    pub fn secret(&self) -> &str {
        match self {
            Self::Token { secret, .. } | Self::Session { secret, .. } => secret,
        }
    }
}

// The ID and secret after a bearer's prefix.
fn parts(rest: &str) -> Option<(&str, String)> {
    let (id, secret) = rest.split_once('_')?;
    let valid = !secret.is_empty()
        && secret.len() <= 128
        && secret
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
    valid.then(|| (id, secret.to_owned()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Token {
    pub id: TokenId,

    pub name: String,

    // The project the token belongs to and counts against; `None` for a
    // cluster token. What it may do is in its relationships.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,

    pub created_at: UnixMillis,

    pub expires_at: UnixMillis,

    pub created_by: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<UnixMillis>,
}

impl Token {
    pub fn usable(&self, now: UnixMillis) -> bool {
        self.revoked_at.is_none() && now < self.expires_at
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateTokenRequest {
    pub request_id: RequestId,

    pub name: String,

    // The role the new token holds, on `on` or on the selected project.
    pub role: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<ObjectTarget>,

    pub ttl_ms: u64,
}

impl Validate for CreateTokenRequest {
    fn validate(&self) -> Result<()> {
        NAME.validate(&self.name)?;
        if self.ttl_ms == 0 || self.ttl_ms > MAX_TOKEN_TTL_MS {
            return Err(Error::invalid(
                "a token lives between 1 millisecond and 365 days",
            ));
        }

        NAME.validate(&self.role)?;
        Ok(())
    }
}

// A created token with its secret; the daemon returns it once.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Created {
    pub token: Token,

    pub bearer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Principal {
    Root,

    Token {
        id: TokenId,
        name: String,
    },

    // A sandbox, and the workload it acts for when it calls the project API.
    Guest {
        instance: InstanceId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        workload: Option<WorkloadId>,
    },

    // A script through `env.CAPSID`.
    Script {
        id: ScriptId,
        name: String,
    },

    // A principal of an SSH certificate, through the SSH gateway.
    Ssh {
        authority: AuthorityId,
        name: String,
        principal: String,
    },

    // A person signed in through an OpenID Connect provider.
    Person {
        provider: OidcId,
        provider_name: String,
        name: String,
        session: SessionId,
    },

    // Through a route.
    ApiKey {
        id: ApiKeyId,
        name: String,
    },

    // Anyone, through a public route.
    Route {
        id: RouteId,
    },
}

impl fmt::Display for Principal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => formatter.write_str("root"),
            Self::Token { id, name } => write!(formatter, "token {name} ({id})"),
            Self::Guest {
                instance,
                workload: None,
            } => write!(formatter, "instance {instance}"),
            Self::Guest {
                instance,
                workload: Some(workload),
            } => write!(formatter, "instance {instance} of workload {workload}"),
            Self::Script { id, name } => write!(formatter, "script {name} ({id})"),
            Self::Ssh {
                name, principal, ..
            } => write!(formatter, "SSH user {principal} of {name}"),
            Self::Person {
                provider_name,
                name,
                ..
            } => write!(formatter, "{name} of {provider_name}"),
            Self::ApiKey { id, name } => write!(formatter, "API key {name} ({id})"),
            Self::Route { id } => write!(formatter, "public route {id}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Whoami {
    pub principal: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    // The caller's roles; root holds every action and lists none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<Relationship>,

    // The groups a person signed in with, as subjects.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<Subject>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub api_endpoints: Vec<ApiEndpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ApiEndpoint {
    pub node: NodeId,

    pub address: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn role(name: &str) -> Result<Role> {
        Role::get_built_in(name).ok_or_else(|| Error::invalid(format!("no role {name}")))
    }

    #[test]
    fn test_built_in_roles_grant_in_order() -> Result<()> {
        let read: Action = "instance.read".parse()?;
        let output: Action = "instance.output".parse()?;
        let tokens: Action = "token.write".parse()?;
        let projects: Action = "project.write".parse()?;
        let viewer = role(VIEWER)?;
        let member = role(MEMBER)?;
        let admin = role(ADMIN)?;
        let operator = role(OPERATOR)?;
        assert!(viewer.allows(read) && !viewer.allows(output));
        assert!(member.allows(output) && !member.allows(tokens));
        // Every kind a project holds, egress policies included.
        assert!(member.allows("egress.write".parse()?));
        // An admin writes the projects below its own: a project is written
        // from its parent, so no admin raises its own project's terms.
        assert!(admin.allows(tokens) && admin.allows(projects) && !member.allows(projects));
        assert!(operator.allows(projects) && !operator.allows(read));
        assert!(role(CLUSTER_ADMIN)?.allows("cluster.write".parse()?));
        // Profiles are written where they are owned: an admin sells its own
        // project's profiles to the projects below it.
        let profiles: Action = "profile.write".parse()?;
        let restrict: Action = "restriction.write".parse()?;
        assert!(operator.allows(profiles) && operator.allows("profile.read".parse()?));
        assert!(admin.allows(profiles) && !member.allows("profile.read".parse()?));
        assert!(admin.allows(restrict) && !member.allows(restrict));
        assert!(viewer.allows("restriction.read".parse()?));
        // A member runs a workload's declared actions; a viewer does not.
        let act: Action = "workload.act".parse()?;
        assert!(member.allows(act) && !viewer.allows(act));
        // A developer reads and creates projects below; it writes nothing.
        let developer = role(DEVELOPER)?;
        let create: Action = "project.act".parse()?;
        assert!(developer.allows(create) && developer.allows(read));
        assert!(!developer.allows(projects) && !developer.allows("instance.write".parse()?));
        assert!(admin.allows(create) && operator.allows(create) && !member.allows(create));
        Ok(())
    }

    #[test]
    fn test_action_patterns_parse_match_and_cover() -> Result<()> {
        let every: ActionPattern = "*".parse()?;
        let instances: ActionPattern = "instance.*".parse()?;
        let reads: ActionPattern = "*.read".parse()?;
        let exact: ActionPattern = "instance.read".parse()?;
        assert!(instances.matches("instance.exec".parse()?));
        assert!(!instances.matches("volume.read".parse()?));
        assert!(reads.matches("volume.read".parse()?));
        assert!(every.covers(instances) && instances.covers(exact) && reads.covers(exact));
        assert!(!exact.covers(instances) && !instances.covers(reads));
        assert_eq!(instances.to_string(), "instance.*");
        assert!("instance".parse::<ActionPattern>().is_err());
        assert!("instance.fly".parse::<ActionPattern>().is_err());
        assert!("instance.*".parse::<Action>().is_err());
        Ok(())
    }

    #[test]
    fn test_subject_targets_name_tokens_scripts_and_ssh_principals() -> Result<()> {
        let ssh: SubjectTarget = "ssh/ops/alice".parse()?;
        assert_eq!(ssh.kind, SubjectKind::Ssh);
        assert_eq!(ssh.name, "ops/alice");
        assert_eq!(ssh.to_string(), "ssh/ops/alice");
        assert_eq!(
            "token/ci".parse::<SubjectTarget>()?.kind,
            SubjectKind::Token
        );
        for invalid in ["ssh/ops", "ssh/ops/", "ssh//alice", "token/", "user/alice"] {
            assert!(invalid.parse::<SubjectTarget>().is_err(), "{invalid}");
        }
        let principal = Principal::Ssh {
            authority: AuthorityId::new(),
            name: "ops".to_owned(),
            principal: "alice".to_owned(),
        };
        assert_eq!(principal.to_string(), "SSH user alice of ops");
        Ok(())
    }

    #[test]
    fn test_object_targets_name_grantable_objects() -> Result<()> {
        assert_eq!("cluster".parse::<ObjectTarget>()?, ObjectTarget::cluster());
        assert_eq!(
            "project".parse::<ObjectTarget>()?,
            ObjectTarget::selected_project()
        );
        let workload: ObjectTarget = "workload/web".parse()?;
        assert_eq!(workload.kind, ObjectKind::Workload);
        assert_eq!(workload.to_string(), "workload/web");
        assert!("workload".parse::<ObjectTarget>().is_err());
        assert!("cluster/x".parse::<ObjectTarget>().is_err());
        assert!("activity/x".parse::<ObjectTarget>().is_err());
        Ok(())
    }

    #[test]
    fn test_bearers_round_trip_and_reject_malformed_values() -> Result<()> {
        let bearer = Bearer::Token {
            id: TokenId::new(),
            secret: "abc-DEF_123".into(),
        };
        assert_eq!(Bearer::parse(&bearer.encode())?, bearer);
        let session = Bearer::Session {
            id: SessionId::new(),
            secret: "abc".into(),
        };
        assert!(session.encode().starts_with("capsid_session_"));
        assert_eq!(Bearer::parse(&session.encode())?, session);
        assert!(Bearer::parse("capsid_session_nothex_secret").is_err());
        assert!(Bearer::parse("capsid_nothex_secret").is_err());
        assert!(Bearer::parse("token").is_err());
        assert!(Bearer::parse(&format!("capsid_{}_", TokenId::new().simple())).is_err());
        Ok(())
    }
}
