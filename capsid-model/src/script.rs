use std::{collections::BTreeMap, num::NonZeroU16};

use capsid_core::{len_u64, named_enum};
use capsid_protocol::{ContentDigest, secrets::OnChange};
use serde::{Deserialize, Serialize};

use crate::{
    DurableClassId, Name, ProjectId, RequestId, ScriptId, SecretBindings, Validate,
    access::Principal,
    conversion::to_u32,
    error::{Error, Result},
    job::schedule::Schedule,
    profile::{Ceiling, Terms},
    time::UnixMillis,
    validate_secret_bindings,
};

// Guest port 8788, where a script host takes requests that name their script,
// from `capsid script fetch`; it is reached only through the API.
pub const CONTROL_PORT: NonZeroU16 = NonZeroU16::MIN.saturating_add(8787);

// The request header that names the script on the control port.
pub const SCRIPT_HEADER: &str = "x-capsid-script";

// The most scripts the cluster holds across every project.
pub const MAX_SCRIPTS: u64 = 1024;

// The versions a script keeps; deploying past this drops the oldest ones
// that are not active.
pub const MAX_VERSIONS: usize = 16;

pub const MAX_MODULES: usize = 256;

pub const MAX_SOURCE_BYTES: usize = 1024 * 1024;

const MAX_MODULE_NAME_BYTES: usize = 256;

const MAX_BINDING_NAME_BYTES: usize = 128;

const MAX_ROUTES: usize = 16;

const MAX_HOST_BYTES: usize = 253;

const MAX_PATH_BYTES: usize = 1024;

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

pub(crate) const MAX_WALL_MS: u64 = 600_000;

pub(crate) const MAX_SUBREQUESTS: u32 = 10_000;

fn default_path() -> String {
    "/".to_owned()
}

// How a script is reached and what its handlers see. The modules travel
// beside it in a deploy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // The module whose default export holds the handlers.
    pub main: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<Route>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vars: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: SecretBindings,

    // Names in `env` bound to durable classes of the project that this
    // script backs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub durables: BTreeMap<String, Name>,

    // Values left out get the project's defaults when the version is created.
    #[serde(default, skip_serializing_if = "LimitRequest::is_empty")]
    pub limits: LimitRequest,

    // Five-field cron expressions in UTC; each slot runs `scheduled` once.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crons: Vec<String>,
}

// A request whose host and path match reaches the script on the script
// host's published port. Without a host, any host matches.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,

    #[serde(default = "default_path")]
    pub path: String,
}

// What one invocation of a version may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    pub wait_until_ms: Option<u64>,
}

impl LimitRequest {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    fn requested(&self) -> [(Ceiling, Option<u64>); 5] {
        [
            (Ceiling::ScriptCpuMs, self.cpu_ms),
            (Ceiling::ScriptMemoryMib, self.memory_mib.map(u64::from)),
            (Ceiling::ScriptWallMs, self.wall_ms),
            (Ceiling::ScriptSubrequests, self.subrequests.map(u64::from)),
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
#[serde(deny_unknown_fields)]
pub struct Module {
    pub name: String,

    pub kind: ModuleKind,

    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
        if self.routes.len() > MAX_ROUTES {
            return Err(Error::invalid(format!(
                "a script has at most {MAX_ROUTES} routes"
            )));
        }

        for route in &self.routes {
            route.validate()?;
        }

        let mut routes = self.routes.clone();
        routes.sort();
        routes.dedup();
        if routes.len() != self.routes.len() {
            return Err(Error::invalid("a script lists a route twice"));
        }

        if self.vars.len() + self.secrets.len() + self.durables.len() > MAX_BINDINGS {
            return Err(Error::invalid(format!(
                "a script has at most {MAX_BINDINGS} vars, secrets, and durable bindings"
            )));
        }

        for (name, value) in &self.vars {
            validate_binding_name(name)?;
            if value.len() > MAX_VAR_BYTES {
                return Err(Error::invalid(format!(
                    "script var {name} is longer than {MAX_VAR_BYTES} bytes"
                )));
            }
        }

        for name in self.secrets.keys() {
            validate_binding_name(name)?;
        }

        for name in self.durables.keys() {
            validate_binding_name(name)?;
            if self.vars.contains_key(name) || self.secrets.contains_key(name) {
                return Err(Error::invalid(format!(
                    "script binding {name} is both a durable binding and a var or secret"
                )));
            }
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

impl Route {
    // Whether a request for `host` and `path` reaches this route: the host is
    // the same, without its port, and the path starts with the route's path at
    // a segment boundary.
    pub fn matches(&self, host: Option<&str>, path: &str) -> bool {
        let host_matches = match (&self.host, host) {
            (None, _) => true,
            (Some(route), Some(host)) => {
                let host = host.rsplit_once(':').map_or(host, |(name, port)| {
                    if port.bytes().all(|byte| byte.is_ascii_digit()) {
                        name
                    } else {
                        host
                    }
                });
                route.eq_ignore_ascii_case(host)
            }
            (Some(_), None) => false,
        };
        let prefix = self.path.trim_end_matches('/');
        host_matches
            && (prefix.is_empty()
                || path == prefix
                || path
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with(['/', '?'])))
    }
}

impl Validate for Route {
    fn validate(&self) -> Result<()> {
        if let Some(host) = &self.host
            && (host.is_empty()
                || host.len() > MAX_HOST_BYTES
                || !host.bytes().all(|byte| {
                    byte.is_ascii_lowercase() || byte.is_ascii_digit() || b".-".contains(&byte)
                }))
        {
            return Err(Error::invalid(
                "a route host is a lowercase DNS name without a port",
            ));
        }

        if !self.path.starts_with('/')
            || self.path.len() > MAX_PATH_BYTES
            || self
                .path
                .bytes()
                .any(|byte| byte.is_ascii_control() || byte == b' ')
        {
            return Err(Error::invalid(
                "a route path starts with / and has no spaces",
            ));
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
    pub enum ScriptState {
        Active = "active",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

    pub state: ScriptState,

    pub created_at: UnixMillis,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum VersionState {
        // Waiting for a script host to load it.
        Validating = "validating",
        Ready = "ready",
        Failed = "failed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,

    pub modules: Vec<Module>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    pub request_id: RequestId,

    // The version number to activate; without one, the ready version before
    // the active one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub script: Script,

    pub versions: Vec<Version>,
}

// What a script host needs to route a script's requests and run its crons.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostScript {
    pub name: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<ContentDigest>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<Route>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crons: Vec<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cron_slots: Vec<UnixMillis>,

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

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owned: Vec<OwnedShard>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnedShard {
    pub index: u16,

    pub generation: u64,
}

// What a script host polls: the project's scripts and durable classes, and
// why a budget on a script meter refuses invocations while one does.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostView {
    pub scripts: Vec<HostScript>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub durables: Vec<HostClass>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
}

// What a script host's invocations used since its last acknowledged report.
// A host sends a report again with the same sequence number until the
// controller takes it, and the controller counts each sequence number of an
// attempt once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeterReport {
    pub sequence: u64,

    pub scripts: Vec<ScriptMeter>,
}

impl Validate for MeterReport {
    fn validate(&self) -> Result<()> {
        if self.scripts.len() > MAX_METERED_SCRIPTS {
            return Err(Error::invalid(format!(
                "a meter report covers at most {MAX_METERED_SCRIPTS} scripts"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScriptMeter {
    pub script: Name,

    pub invocations: u64,

    pub cpu_ms: u64,
}

pub const MAX_METERED_SCRIPTS: usize = 256;

// A version as a script host loads it, with its secrets resolved into `env`.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

    pub limits: Limits,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableBinding {
    pub class: Name,

    pub id: DurableClassId,

    pub shards: u16,
}

// What a script host learned from loading a version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Validation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// A script host's claim on one cron slot; only the first claim runs it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronClaim {
    pub cron: usize,

    pub slot: UnixMillis,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub claimed: bool,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn spec() -> Result<Spec> {
        Ok(serde_json::from_value(serde_json::json!({
            "name": "hello",
            "main": "index.js",
            "routes": [{"host": "hello.example", "path": "/api"}],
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
    fn test_a_spec_checks_its_routes_bindings_limits_and_crons() -> Result {
        spec()?.validate()?;
        let mut bad = spec()?;
        bad.vars.insert("CAPSID_X".to_owned(), "1".to_owned());
        assert!(bad.validate().is_err());
        let mut bad = spec()?;
        bad.crons = vec!["not a cron".to_owned()];
        assert!(bad.validate().is_err());
        let mut bad = spec()?;
        bad.routes.push(Route {
            host: Some("Upper.Example".to_owned()),
            path: "/".to_owned(),
        });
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
    fn test_a_route_matches_its_host_and_path_prefix() {
        let route = Route {
            host: Some("hello.example".to_owned()),
            path: "/api".to_owned(),
        };
        assert!(route.matches(Some("hello.example"), "/api"));
        assert!(route.matches(Some("hello.example:8080"), "/api/users"));
        assert!(route.matches(Some("HELLO.example"), "/api?x=1"));
        assert!(!route.matches(Some("hello.example"), "/apix"));
        assert!(!route.matches(Some("other.example"), "/api"));
        assert!(!route.matches(None, "/api"));
        let any = Route {
            host: None,
            path: "/".to_owned(),
        };
        assert!(any.matches(None, "/anything"));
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
