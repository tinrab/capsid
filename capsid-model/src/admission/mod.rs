use std::{collections::BTreeSet, fmt};

use capsid_core::{named_enum, range, units::MIB};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{
    HookId, NAME, ProjectId, RequestId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

pub const MAX_HOOKS: u64 = 16;

pub const DEFAULT_TIMEOUT_MS: u32 = 2_000;

const MIN_TIMEOUT_MS: u32 = 100;

const MAX_TIMEOUT_MS: u32 = 10_000;

const MAX_URL_BYTES: usize = 2_048;

// The most of a hook's reason a caller sees, and of a failure a hook keeps.
pub const MAX_REASON_BYTES: usize = 512;

// The most a hook may answer.
pub const MAX_ANSWER_BYTES: u64 = MIB;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Operation {
        Deploy = "deploy",
        Create = "create",
        Run = "run",
        Function = "function",
        Pool = "pool",
        // An object of a kind that a project declared.
        Object = "object",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Mode {
        #[default]
        Validate = "validate",
        Mutate = "mutate",
    }
}

named_enum! {
    // What a request meets when the hook cannot answer.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Failure {
        #[default]
        Deny = "deny",
        Allow = "allow",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    // A script of the hook's project, served by one of its script hosts.
    Script { script: String },

    // An HTTPS endpoint outside the cluster's blocked ranges.
    Url { url: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HookSpec {
    pub target: Target,

    pub operations: BTreeSet<Operation>,

    #[serde(default)]
    pub mode: Mode,

    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u32,

    #[serde(default)]
    pub failure: Failure,
}

fn default_timeout_ms() -> u32 {
    DEFAULT_TIMEOUT_MS
}

impl Validate for HookSpec {
    fn validate(&self) -> Result<()> {
        if self.operations.is_empty() {
            let names = Operation::ALL
                .iter()
                .map(|operation| operation.as_str())
                .collect::<Vec<_>>();
            return Err(Error::invalid(format!(
                "a hook applies to at least one of {}",
                names.join(", ")
            )));
        }

        range::check(
            "timeout_ms",
            self.timeout_ms,
            MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS,
        )?;

        match &self.target {
            Target::Script { script } => Ok(NAME.validate(script)?),
            Target::Url { url } => validate_url(url).map(|_| ()),
        }
    }
}

// An HTTPS URL with a host name or an address, and no credentials.
pub fn validate_url(url: &str) -> Result<Url> {
    let invalid = || Error::invalid("a hook URL is https://HOST[:PORT]/PATH, without credentials");
    if url.len() > MAX_URL_BYTES {
        return Err(invalid());
    }

    let parsed = Url::parse(url).map_err(|error| invalid().with_source(error))?;
    if parsed.scheme() != "https"
        || parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(parsed)
}

pub fn validate_hook_name(name: &str) -> Result<()> {
    Ok(NAME.validate(name)?)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Hook {
    pub id: HookId,

    pub project: ProjectId,

    pub name: String,

    pub spec: HookSpec,

    // The last time the hook could not answer, and why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<HookFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HookFailure {
    pub at: UnixMillis,

    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutHook {
    pub spec: HookSpec,
}

// What a hook receives: the request it decides on, and the spec as the
// hooks before it left it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HookRequest {
    pub operation: Operation,

    // The path of the project the request is in.
    pub project: String,

    // The principal that sent the request.
    pub principal: String,

    pub request_id: RequestId,

    pub spec: Value,
}

// What a hook answers. A mutating hook may return the whole new spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HookAnswer {
    pub allow: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<Value>,
}

// What one hook did to one request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub hook: String,

    // The path of the hook's project.
    pub project: String,

    pub decision: Decision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Decision {
    Allowed,

    // The dotted paths a mutating hook changed.
    Changed { paths: Vec<String> },

    Refused { reason: String },

    // The hook could not answer; `allowed` when its failure policy let the
    // request through.
    Failed { reason: String, allowed: bool },
}

impl fmt::Display for Outcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "hook={} project={} ", self.hook, self.project)?;
        match &self.decision {
            Decision::Allowed => formatter.write_str("allowed"),
            Decision::Changed { paths } => write!(formatter, "changed {}", paths.join(",")),
            Decision::Refused { reason } => write!(formatter, "refused: {reason}"),
            Decision::Failed {
                reason,
                allowed: true,
            } => write!(formatter, "failed, allowed: {reason}"),
            Decision::Failed {
                reason,
                allowed: false,
            } => write!(formatter, "failed, refused: {reason}"),
        }
    }
}

// The submitted spec and the spec the hooks admitted under one request ID,
// so a retry replays without calling the hooks again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Admitted {
    pub operation: Operation,

    pub submitted: ContentDigest,

    pub spec: Value,
}

// The reason as a caller sees it: bounded, on one line.
pub fn bounded_reason(reason: &str) -> String {
    let line: String = reason
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let mut end = line.len().min(MAX_REASON_BYTES);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    line[..end].trim().to_owned()
}

#[cfg(test)]
mod tests;
