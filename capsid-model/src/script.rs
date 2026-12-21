use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use capsid_core::{
    is_default, len_u64, named_enum, range,
    units::{DAY_MS, MINUTE_MS, SECOND_MS},
};
use capsid_protocol::{ContentDigest, Probe, TcpProbe, Timing, secrets::OnChange};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, ChildBudget, DurableClassId, EgressPolicy, Instance, Name, ProjectId,
    RegistryReference, RequestId, Resources, Runtime, ScriptId, SecretBindings, Validate,
    WorkloadId,
    access::Principal,
    autoscale::{Policy, Source},
    bucket, ca,
    conversion::to_u32,
    durable,
    error::{Error, Result},
    event,
    job::schedule::Schedule,
    kms, ledger,
    profile::{Ceiling, Terms},
    spec::Launch,
    time::UnixMillis,
    validate_secret_bindings,
    workload::{self, Disruption, Kind, MAX_REPLICAS, Template},
};

// Guest port 8788, where a script host takes requests that name their script:
// from edges, from `capsid script fetch`, and from workers for durables. It is
// reached only through Capsid.
pub const CONTROL_PORT: NonZeroU16 = NonZeroU16::MIN.saturating_add(8787);

// The request header that names the script on the control port, and on a
// script host's requests to the guest API.
pub const SCRIPT_HEADER: &str = "x-capsid-script";

// The names in `env` that Capsid binds itself: the project API, and the
// script's sandboxes when it declares a budget for them.
pub const API_BINDING: &str = "CAPSID";

pub const SANDBOXES_BINDING: &str = "SANDBOXES";

// The service workload that runs a project's scripts. The leader deploys it
// while the project has a script or a script durable class, and nobody else
// may change it.
pub const HOST_WORKLOAD: &str = "script-host";

// Where the image that the daemon provides for script hosts keeps
// `capsid-isolate`.
const HOST_PROGRAM: &str = "/capsid-isolate";

// What a host's workload names as its image; the image comes from the
// daemon's assets, never from a registry or the project's catalog.
pub const HOST_IMAGE: &str = "capsid-isolate";

// How long a host that is replaced goes on with the answers it streams.
const HOST_DRAIN_MS: u64 = MINUTE_MS;

// Requests one host replica takes at a time before the autoscaler adds one.
const HOST_CONCURRENCY: u32 = 64;

// How busy a host's CPUs may be before the autoscaler adds one.
const HOST_CPU_PERCENT: u8 = 70;

const MIN_HOST_MEMORY_MIB: u32 = 256;

const MAX_HOST_MEMORY_MIB: u32 = 65_536;

const MAX_HOST_VCPUS: u8 = 64;

// The most scripts the cluster holds across every project.
pub const MAX_SCRIPTS: u64 = 1024;

// The versions a script keeps; deploying past this drops the oldest ones
// that are not active.
pub const MAX_VERSIONS: usize = 16;

pub const MAX_MODULES: usize = 256;

pub const MAX_SOURCE_BYTES: usize = 1024 * 1024;

const MAX_MODULE_NAME_BYTES: usize = 256;

const MAX_BINDING_NAME_BYTES: usize = 128;

// Vars, secrets, and durable bindings together, as open-compute bounds a
// Worker's `env`.
const MAX_BINDINGS: usize = 128;

const MAX_VAR_BYTES: usize = 5 * 1024;

const MAX_CRONS: usize = 4;

// Names that `env` keeps for the platform.
const RESERVED_PREFIX: &str = "CAPSID_";

pub(crate) const MAX_CPU_MS: u64 = 300_000;

pub(crate) const MAX_MEMORY_MIB: u32 = 512;

pub(crate) const MIN_MEMORY_MIB: u32 = 16;

pub const MAX_WALL_MS: u64 = 600_000;

pub(crate) const MAX_SUBREQUESTS: u32 = 10_000;

pub(crate) const MIN_STREAM_MS: u64 = SECOND_MS;

pub(crate) const MAX_STREAM_MS: u64 = DAY_MS;

// How a script is reached and what its handlers see. The modules travel
// beside it in a deploy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // The module whose default export holds the handlers.
    pub main: String,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vars: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: SecretBindings,

    // Names in `env` bound to durable classes of the project that this
    // script backs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub durables: BTreeMap<String, Name>,

    // Names in `env` bound to buckets of the project.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, Name>,

    // Names in `env` bound to KMS keys of the project.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kms: BTreeMap<String, kms::Binding>,

    // Names in `env` bound to certificate authorities of the project.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ca: BTreeMap<String, ca::Binding>,

    // Names in `env` bound to functions of the project, called with JSON.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub functions: BTreeMap<String, Name>,

    // Names in `env` bound to ledgers of the project; the controller pins
    // each to its ledger when the version is created.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ledgers: BTreeMap<String, ledger::Binding>,

    // What the script's sandboxes may use together; without it, the script
    // starts none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandboxes: Option<ChildBudget>,

    // The kinds of its project's events that the `event` handler receives.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub events: BTreeSet<event::Kind>,

    // Whether the script also reads those events from the projects below its
    // own, of the kinds its roles let it read.
    #[serde(default, skip_serializing_if = "is_default")]
    pub events_below: bool,

    // Values left out get the project's defaults when the version is created.
    #[serde(default, skip_serializing_if = "LimitRequest::is_empty")]
    pub limits: LimitRequest,

    // Five-field cron expressions in UTC; each slot runs `scheduled` once.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crons: Vec<String>,
}

// What one invocation of a version may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Limits {
    // CPU time one invocation may use, not counting time spent waiting.
    pub cpu_ms: u64,

    // The heap of the script's isolate.
    pub memory_mib: u32,

    // How long a request waits for the response.
    pub wall_ms: u64,

    // Outbound fetches one invocation may make.
    pub subrequests: u32,

    // How long the body of a streamed response may take.
    pub stream_ms: u64,

    // How long `ctx.waitUntil` work may run after the response.
    pub wait_until_ms: u64,
}

// What Capsid gives a value that neither the spec nor the profile sets.
impl Default for Limits {
    fn default() -> Self {
        Self {
            cpu_ms: 30_000,
            memory_mib: 128,
            wall_ms: 60_000,
            subrequests: 1000,
            stream_ms: 600_000,
            wait_until_ms: 30_000,
        }
    }
}

impl Limits {
    // These limits lowered to the project's current ceilings, so a lower
    // ceiling applies to the next invocation without a new version.
    pub fn within(self, terms: &Terms) -> Self {
        let ceiling = |ceiling| terms.ceiling(ceiling);
        Self {
            cpu_ms: self.cpu_ms.min(ceiling(Ceiling::ScriptCpuMs)),
            memory_mib: lower(self.memory_mib, ceiling(Ceiling::ScriptMemoryMib)),
            wall_ms: self.wall_ms.min(ceiling(Ceiling::ScriptWallMs)),
            subrequests: lower(self.subrequests, ceiling(Ceiling::ScriptSubrequests)),
            stream_ms: self.stream_ms.min(ceiling(Ceiling::ScriptStreamMs)),
            wait_until_ms: self.wait_until_ms.min(ceiling(Ceiling::ScriptWaitUntilMs)),
        }
    }
}

// `value` lowered to `ceiling`; a ceiling beyond `u32` lowers nothing.
fn lower(value: u32, ceiling: u64) -> u32 {
    u32::try_from(ceiling).map_or(value, |ceiling| value.min(ceiling))
}

// The limits a spec asks for; each one left out gets the project's default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct LimitRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_ms: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mib: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub wall_ms: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub subrequests: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_ms: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_until_ms: Option<u64>,
}

impl LimitRequest {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    fn requested(&self) -> [(Ceiling, Option<u64>); 6] {
        [
            (Ceiling::ScriptCpuMs, self.cpu_ms),
            (Ceiling::ScriptMemoryMib, self.memory_mib.map(u64::from)),
            (Ceiling::ScriptWallMs, self.wall_ms),
            (Ceiling::ScriptSubrequests, self.subrequests.map(u64::from)),
            (Ceiling::ScriptStreamMs, self.stream_ms),
            (Ceiling::ScriptWaitUntilMs, self.wait_until_ms),
        ]
    }

    // The limits a new version gets in a project under `terms`.
    pub fn resolve(&self, terms: &Terms) -> Result<Limits> {
        let resolve = |ceiling, requested| -> Result<u64> {
            terms
                .resolve(ceiling, requested)?
                .ok_or_else(|| Error::internal("every script limit has a default"))
        };
        Ok(Limits {
            cpu_ms: resolve(Ceiling::ScriptCpuMs, self.cpu_ms)?,
            memory_mib: to_u32(
                resolve(Ceiling::ScriptMemoryMib, self.memory_mib.map(u64::from))?,
                "script memory_mib",
            )?,
            wall_ms: resolve(Ceiling::ScriptWallMs, self.wall_ms)?,
            subrequests: to_u32(
                resolve(Ceiling::ScriptSubrequests, self.subrequests.map(u64::from))?,
                "script subrequests",
            )?,
            stream_ms: resolve(Ceiling::ScriptStreamMs, self.stream_ms)?,
            wait_until_ms: resolve(Ceiling::ScriptWaitUntilMs, self.wait_until_ms)?,
        })
    }
}

impl Validate for LimitRequest {
    fn validate(&self) -> Result<()> {
        for (ceiling, value) in self.requested() {
            if let Some(value) = value {
                let field = ceiling.as_str().trim_start_matches("script_");
                ceiling.check_range(&format!("limits.{field}"), value)?;
            }
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum ModuleKind {
        Esm = "esm",
        Text = "text",
        Json = "json",
    }
}

impl ModuleKind {
    // The kind a module file's extension stands for.
    pub fn of(name: &str) -> Option<Self> {
        let extension = name.rsplit_once('.')?.1;
        match extension {
            "js" | "mjs" => Some(Self::Esm),
            "txt" | "html" | "css" | "md" | "svg" => Some(Self::Text),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Module {
    pub name: String,

    pub kind: ModuleKind,

    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ModuleEntry {
    pub name: String,

    pub kind: ModuleKind,

    pub digest: ContentDigest,

    pub size: u64,
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        validate_module_name(&self.main)?;
        let names: Vec<&String> = self
            .vars
            .keys()
            .chain(self.secrets.keys())
            .chain(self.durables.keys())
            .chain(self.buckets.keys())
            .chain(self.kms.keys())
            .chain(self.ca.keys())
            .chain(self.functions.keys())
            .chain(self.ledgers.keys())
            .collect();
        if names.len() > MAX_BINDINGS {
            return Err(Error::invalid(format!(
                "a script has at most {MAX_BINDINGS} vars, secrets, and bindings"
            )));
        }

        if self.events_below && self.events.is_empty() {
            return Err(Error::invalid(
                "events_below reads the events a script declares, and it declares none",
            ));
        }

        let mut seen = BTreeSet::from([API_BINDING, SANDBOXES_BINDING]);
        for name in names {
            validate_binding_name(name)?;
            if !seen.insert(name.as_str()) {
                return Err(Error::invalid(format!(
                    "script binding {name} is bound twice or is one Capsid binds"
                )));
            }
        }

        for (name, value) in &self.vars {
            if value.len() > MAX_VAR_BYTES {
                return Err(Error::invalid(format!(
                    "script var {name} is longer than {MAX_VAR_BYTES} bytes"
                )));
            }
        }

        for bucket in self.buckets.values() {
            bucket::validate_name(bucket)?;
        }

        kms::Binding::validate_all(self.kms.values())?;
        ledger::Binding::validate_all(&self.ledgers.values().cloned().collect::<Vec<_>>())?;
        ca::Binding::validate_all(self.ca.values())?;

        if let Some(budget) = &self.sandboxes {
            budget.validate()?;
        }

        validate_secret_bindings(&self.secrets, &self.vars)?;
        // A host reads the newest revision each time it loads the version.
        if self
            .secrets
            .values()
            .any(|binding| binding.on_change != OnChange::Nothing)
        {
            return Err(Error::invalid("a script's secrets take no change reaction"));
        }

        self.limits.validate()?;
        if self.crons.len() > MAX_CRONS {
            return Err(Error::invalid(format!(
                "a script has at most {MAX_CRONS} crons"
            )));
        }

        for cron in &self.crons {
            Schedule::create(cron, None)?;
        }
        Ok(())
    }
}

fn validate_binding_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > MAX_BINDING_NAME_BYTES
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        || name.as_bytes()[0].is_ascii_digit()
    {
        return Err(Error::invalid(format!(
            "script binding {name:?} is not an identifier"
        )));
    }

    if name.starts_with(RESERVED_PREFIX) {
        return Err(Error::invalid(format!(
            "script binding names starting with {RESERVED_PREFIX} are reserved"
        )));
    }
    Ok(())
}

// A module name is a relative path of plain segments, such as `lib/util.js`.
fn validate_module_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > MAX_MODULE_NAME_BYTES
        || name.starts_with('/')
        || name
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        || name
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b'\\' || byte == b' ')
    {
        return Err(Error::invalid(format!(
            "module name {name:?} is not a relative path"
        )));
    }

    if ModuleKind::of(name).is_none() {
        return Err(Error::invalid(format!(
            "module {name:?} has no known extension: .js, .mjs, .json, or a text file"
        )));
    }
    Ok(())
}

// Checks a deploy's modules and puts them in their canonical order, sorted
// by name, which the version's digest covers.
pub fn canonical_modules(spec: &Spec, mut modules: Vec<Module>) -> Result<Vec<Module>> {
    if modules.is_empty() || modules.len() > MAX_MODULES {
        return Err(Error::invalid(format!(
            "a script has between 1 and {MAX_MODULES} modules"
        )));
    }

    modules.sort_by(|a, b| a.name.cmp(&b.name));
    let mut total = 0usize;
    for (index, module) in modules.iter().enumerate() {
        validate_module_name(&module.name)?;
        if ModuleKind::of(&module.name) != Some(module.kind) && module.kind != ModuleKind::Text {
            return Err(Error::invalid(format!(
                "module {} does not match its kind",
                module.name
            )));
        }

        if index > 0 && modules[index - 1].name == module.name {
            return Err(Error::invalid(format!(
                "module {} is listed twice",
                module.name
            )));
        }

        if module.kind == ModuleKind::Json
            && serde_json::from_str::<serde_json::Value>(&module.source).is_err()
        {
            return Err(Error::invalid(format!(
                "module {} is not valid JSON",
                module.name
            )));
        }

        total = total.saturating_add(module.source.len());
    }

    if total > MAX_SOURCE_BYTES {
        return Err(Error::invalid(format!(
            "a script's modules hold at most {MAX_SOURCE_BYTES} bytes"
        )));
    }

    let main = modules
        .iter()
        .find(|module| module.name == spec.main)
        .ok_or_else(|| Error::invalid(format!("main module {} is not in the deploy", spec.main)))?;
    if main.kind != ModuleKind::Esm {
        return Err(Error::invalid("the main module is a JavaScript module"));
    }
    Ok(modules)
}

// A version's identity: the digest of its spec and its canonical modules.
pub fn version_digest(spec: &Spec, modules: &[Module]) -> Result<ContentDigest> {
    Ok(ContentDigest::of(&serde_json::to_vec(&(spec, modules))?))
}

pub fn manifest(modules: &[Module]) -> Vec<ModuleEntry> {
    modules
        .iter()
        .map(|module| ModuleEntry {
            name: module.name.clone(),
            kind: module.kind,
            digest: ContentDigest::of(module.source.as_bytes()),
            size: len_u64(module.source.len()),
        })
        .collect()
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum ScriptState {
        Active = "active",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Script {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: ScriptId,

    pub project: ProjectId,

    pub name: Name,

    // The version requests reach.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<ContentDigest>,

    // The number the next version takes.
    pub next_version: u64,

    // The last slot each cron ran, by its index in the active spec.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cron_slots: Vec<UnixMillis>,

    // Set once the active version declares events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,

    pub state: ScriptState,

    pub created_at: UnixMillis,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum VersionState {
        // Waiting for a script host to load it.
        Validating = "validating",
        Ready = "ready",
        Failed = "failed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub id: ContentDigest,

    pub script: ScriptId,

    pub number: u64,

    pub spec: Spec,

    // What the spec asked for, with the project's defaults, when the version
    // was created.
    pub limits: Limits,

    pub modules: Vec<ModuleEntry>,

    pub state: VersionState,

    // Why the script host could not load it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,

    pub modules: Vec<Module>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PushRequest {
    pub name: String,

    pub reference: RegistryReference,

    // The version number to push; without one, the active version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    pub request_id: RequestId,

    pub reference: RegistryReference,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    pub request_id: RequestId,

    // The version number to activate; without one, the ready version before
    // the active one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub script: Script,

    pub versions: Vec<Version>,
}

// How the project's script host runs. Capsid keeps `replicas` of it, and
// adds more, up to `max_replicas`, for edge requests and CPU.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct HostSettings {
    pub replicas: u16,

    pub max_replicas: u16,

    pub vcpus: u8,

    pub memory_mib: u32,

    pub egress: EgressPolicy,

    pub runtime: Runtime,
}

impl Default for HostSettings {
    fn default() -> Self {
        Self {
            replicas: 1,
            max_replicas: 1,
            vcpus: 1,
            memory_mib: 512,
            egress: EgressPolicy::None,
            runtime: Runtime::default(),
        }
    }
}

impl Validate for HostSettings {
    fn validate(&self) -> Result<()> {
        range::check("replicas", self.replicas, 1..=MAX_REPLICAS)?;
        range::check(
            "max_replicas",
            self.max_replicas,
            self.replicas..=MAX_REPLICAS,
        )?;
        range::check("vcpus", self.vcpus, 1..=MAX_HOST_VCPUS)?;
        range::check(
            "memory_mib",
            self.memory_mib,
            MIN_HOST_MEMORY_MIB..=MAX_HOST_MEMORY_MIB,
        )?;
        // Hosts run Capsid's own image, which Docker and the host runtime
        // can't take without a registry or trust.
        if !matches!(self.runtime, Runtime::Firecracker | Runtime::Gvisor) {
            return Err(Error::invalid(format!(
                "a script host runs on firecracker or gvisor, not {}",
                self.runtime
            )));
        }
        Ok(())
    }
}

impl HostSettings {
    // The service workload that runs the project's scripts with these
    // settings.
    pub fn workload(&self) -> workload::Spec {
        let mut launch = Launch::new(HOST_IMAGE.to_owned());
        launch.argv = vec![HOST_PROGRAM.to_owned(), "serve".to_owned()];
        launch.exposed_ports = vec![CONTROL_PORT];
        launch.readiness = Some(Probe::Tcp(TcpProbe {
            port: CONTROL_PORT,
            timing: Timing::NETWORK,
        }));
        launch.egress = self.egress;
        launch.runtime = self.runtime;
        launch.resources = Resources {
            vcpus: self.vcpus,
            memory_mib: self.memory_mib,
            ..Resources::default()
        };
        workload::Spec {
            failover: workload::FailoverPolicy::ReplaceUnreachable,
            autoscale: (self.max_replicas > self.replicas).then(|| Policy {
                min_replicas: self.replicas,
                max_replicas: self.max_replicas,
                source: Source::Http {
                    concurrency_per_replica: HOST_CONCURRENCY,
                },
                cpu_percent: Some(HOST_CPU_PERCENT),
                ..Policy::default()
            }),
            disruption: Disruption::default(),
            replicas: self.replicas,
            template: Template {
                name: HOST_WORKLOAD.to_owned(),
                kind: Kind::Service,
                tcp: Default::default(),
                job: None,
                update: workload::UpdateSettings {
                    drain_timeout_ms: HOST_DRAIN_MS,
                    ..workload::UpdateSettings::default()
                },
                volumes: BTreeMap::new(),
                ordering: Default::default(),
                actions: BTreeMap::new(),
                launch,
                seed: None,
                sleep_after_ms: None,
                standby: None,
                standby_every_ms: None,
            },
        }
    }
}

// What `capsid script host` shows: the settings, and the workload that runs
// them while the project has scripts.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HostStatus {
    pub settings: HostSettings,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<WorkloadId>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub desired_replicas: u16,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instances: Vec<Instance>,
}

// What a script host needs to run a script's requests and crons.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HostScript {
    pub name: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<ContentDigest>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crons: Vec<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cron_slots: Vec<UnixMillis>,

    // The kinds of events the active version's `event` handler takes.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub events: BTreeSet<event::Kind>,

    // The kinds of the project whose objects the script reconciles.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub kinds: BTreeSet<String>,

    // Versions waiting for a script host to load them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub validating: Vec<ContentDigest>,

    // The active version's limits under the project's current ceilings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<Limits>,
}

// A durable class whose objects the project's script hosts run, with the
// shards that the polling host attempt owns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HostClass {
    pub id: DurableClassId,

    pub name: Name,

    pub script: Name,

    pub export: String,

    pub shards: u16,

    // The most storage one object's database may hold.
    pub storage_mib: u32,

    // An object with no event for this long leaves memory.
    pub idle_ms: u64,

    // The project's ceilings on one object.
    pub limits: durable::Limits,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owned: Vec<OwnedShard>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OwnedShard {
    pub index: u16,

    pub generation: u64,
}

// What a script host polls: the project's scripts and durable classes, and
// why a budget on a script meter refuses invocations while one does.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HostView {
    pub scripts: Vec<HostScript>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub durables: Vec<HostClass>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,

    // Why the host refuses events for objects while a budget on a script or
    // durable meter is used up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused_durables: Option<String>,
}

// What a script host's invocations used since its last acknowledged report.
// A host sends a report again with the same sequence number until the
// controller takes it, and the controller counts each sequence number of an
// attempt once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MeterReport {
    pub sequence: u64,

    pub scripts: Vec<ScriptMeter>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub objects: Vec<ObjectMeter>,

    // The sockets open on each shard the host owns, where that changed
    // since its last report.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sockets: Vec<ShardSockets>,

    // Objects that were reset, the first of them since the last report.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resets: Vec<ObjectReset>,
}

impl Validate for MeterReport {
    fn validate(&self) -> Result<()> {
        if self.scripts.len() > MAX_METERED_SCRIPTS {
            return Err(Error::invalid(format!(
                "a meter report covers at most {MAX_METERED_SCRIPTS} scripts"
            )));
        }

        if self.objects.len() > durable::MAX_REPORTED || self.sockets.len() > durable::MAX_REPORTED
        {
            return Err(Error::invalid(format!(
                "a meter report covers at most {} shards",
                durable::MAX_REPORTED
            )));
        }

        if self.resets.len() > MAX_REPORTED_RESETS {
            return Err(Error::invalid(format!(
                "a meter report names at most {MAX_REPORTED_RESETS} reset objects"
            )));
        }
        Ok(())
    }
}

// What the objects of one shard used: the events that reached them, and how
// many of them were reset and ran their alarm.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectMeter {
    pub class: DurableClassId,

    pub shard: u16,

    // Requests, alarm runs, and socket messages.
    #[serde(default, skip_serializing_if = "is_default")]
    pub requests: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub resets: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub alarms: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub failed_alarms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardSockets {
    pub class: DurableClassId,

    pub shard: u16,

    pub open: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectReset {
    pub class: DurableClassId,

    pub key: String,

    pub reason: String,

    pub at: UnixMillis,
}

pub const MAX_REPORTED_RESETS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ScriptMeter {
    pub script: Name,

    pub invocations: u64,

    pub cpu_ms: u64,
}

pub const MAX_METERED_SCRIPTS: usize = 256;

// A version as a script host loads it, with its secrets resolved into `env`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LoadedVersion {
    pub id: ContentDigest,

    pub script: Name,

    pub main: String,

    pub modules: Vec<Module>,

    pub env: BTreeMap<String, String>,

    // The durable classes bound in `env`, by binding name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub durables: BTreeMap<String, DurableBinding>,

    // The buckets bound in `env`, by binding name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, Name>,

    // The KMS keys bound in `env`, by binding name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kms: BTreeMap<String, Name>,

    // The certificate authorities bound in `env`, by binding name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ca: BTreeMap<String, Name>,

    // The functions bound in `env`, by binding name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub functions: BTreeMap<String, Name>,

    // The ledgers bound in `env`, by binding name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ledgers: BTreeMap<String, ledger::Binding>,

    // Whether `env` has `SANDBOXES`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub sandboxes: bool,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub events: BTreeSet<event::Kind>,

    pub limits: Limits,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DurableBinding {
    pub class: Name,

    pub id: DurableClassId,

    pub shards: u16,
}

// What a script host learned from loading a version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Validation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// A script host's claim on one cron slot; only the first claim runs it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CronClaim {
    pub cron: usize,

    pub slot: UnixMillis,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub claimed: bool,
}

// How long a script host holds the delivery of a script's events after it
// last asked; another host takes over once it lapses.
pub const EVENT_LEASE_MS: u64 = 30_000;

// How far a script's `event` handler has come through its project's events,
// and which script host attempt delivers them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    // The sequence of the last event the handler took or skipped.
    pub after: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<AttemptId>,

    pub held_until: UnixMillis,
}

// A script host's claim on delivering a script's events, with how far its
// last batch got.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EventClaim {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered: Option<u64>,
}

// Whether the asking host delivers the script's events, and from where.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EventLease {
    pub held: bool,

    pub after: u64,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn spec() -> Result<Spec> {
        Ok(serde_json::from_value(serde_json::json!({
            "name": "hello",
            "main": "index.js",
            "vars": {"GREETING": "hi"},
            "crons": ["*/5 * * * *"],
        }))?)
    }

    fn module(name: &str, source: &str) -> Module {
        Module {
            name: name.to_owned(),
            kind: ModuleKind::of(name).unwrap_or(ModuleKind::Text),
            source: source.to_owned(),
        }
    }

    #[test]
    fn test_a_spec_checks_its_bindings_limits_and_crons() -> Result {
        spec()?.validate()?;
        let mut bad = spec()?;
        bad.vars.insert("CAPSID_X".to_owned(), "1".to_owned());
        assert!(bad.validate().is_err());
        let mut bad = spec()?;
        bad.crons = vec!["not a cron".to_owned()];
        assert!(bad.validate().is_err());
        let mut bad = spec()?;
        bad.limits.memory_mib = Some(1);
        assert!(bad.validate().is_err());
        let mut bound = spec()?;
        bound
            .durables
            .insert("ROOMS".to_owned(), Name::create("rooms")?);
        bound.validate()?;
        let mut bad = bound.clone();
        bad.durables
            .insert("GREETING".to_owned(), Name::create("rooms")?);
        assert!(bad.validate().is_err());
        let mut bad = bound.clone();
        bad.durables
            .insert("CAPSID_ROOMS".to_owned(), Name::create("rooms")?);
        assert!(bad.validate().is_err());
        let mut bad = bound;
        for index in 0..MAX_BINDINGS {
            bad.vars.insert(format!("VAR_{index}"), String::new());
        }
        assert!(bad.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_script_host_settings_are_bounded() {
        let valid = |settings: HostSettings| settings.validate().is_ok();
        assert!(valid(HostSettings::default()));
        assert!(!valid(HostSettings {
            replicas: 0,
            ..HostSettings::default()
        }));
        assert!(!valid(HostSettings {
            replicas: 2,
            max_replicas: 1,
            ..HostSettings::default()
        }));
        assert!(!valid(HostSettings {
            memory_mib: 64,
            ..HostSettings::default()
        }));
        assert!(valid(HostSettings {
            runtime: Runtime::Gvisor,
            ..HostSettings::default()
        }));
        assert!(!valid(HostSettings {
            runtime: Runtime::Docker,
            ..HostSettings::default()
        }));
        // A fixed count has no autoscaler, and a range has one on edge requests
        // and CPU.
        assert!(HostSettings::default().workload().autoscale.is_none());
        let scaled = HostSettings {
            max_replicas: 4,
            ..HostSettings::default()
        }
        .workload();
        let policy = scaled.autoscale.as_ref();
        assert_eq!(
            policy.map(|policy| (policy.min_replicas, policy.max_replicas)),
            Some((1, 4))
        );
        assert!(policy.is_some_and(|policy| policy.cpu_percent.is_some()));
        assert!(scaled.validate().is_ok());
    }

    #[test]
    fn test_modules_are_sorted_checked_and_digested_the_same_each_time() -> Result {
        let spec = spec()?;
        let modules = vec![
            module("lib/util.js", "export const x = 1;"),
            module("index.js", "export default {}"),
        ];
        let sorted = canonical_modules(&spec, modules.clone())?;
        assert_eq!(sorted[0].name, "index.js");
        let reversed = canonical_modules(&spec, modules.into_iter().rev().collect())?;
        assert_eq!(
            version_digest(&spec, &sorted)?,
            version_digest(&spec, &reversed)?
        );
        assert!(canonical_modules(&spec, vec![module("lib.js", "")]).is_err());
        assert!(canonical_modules(&spec, vec![module("../index.js", "")]).is_err());
        assert!(
            canonical_modules(
                &spec,
                vec![module("index.js", ""), module("data.json", "{nope")]
            )
            .is_err()
        );
        Ok(())
    }
}
