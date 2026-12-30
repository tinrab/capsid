use std::path::Path;

use capsid_core::{
    is_default, len_u64,
    units::{KIB, MIB_PER_GIB, MINUTE_MS},
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    Egress, Error, Result, Validate, gpu,
    secrets::{SecretBindings, validate_secret_bindings},
};

const MAX_STEPS: usize = 64;

const MAX_SCRIPT_BYTES: u64 = 64 * KIB;

// Patterns per step; each may match many files.
const MAX_INPUT_PATTERNS: usize = 64;

pub const MAX_INPUT_FILES: usize = 4096;

const DEFAULT_VCPUS: u8 = 2;

const DEFAULT_MEMORY_MIB: u32 = 2048;

const DEFAULT_WRITABLE_MIB: u32 = 16 * MIB_PER_GIB;

const DEFAULT_TIMEOUT_MS: u64 = 30 * MINUTE_MS;

// Scripts that run one after another on a base image, each saved as an image
// that later builds go on from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Steps {
    #[serde(default)]
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Step {
    // A shell script, run with `/bin/sh -ec` in the directory that holds the
    // inputs.
    pub run: String,

    // Globs of files beside the steps' file that the script reads; their
    // contents are part of the step's key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<String>,

    // A step is a build, so it may fetch.
    #[serde(default = "default_egress")]
    pub egress: Egress,

    #[serde(default, skip_serializing_if = "SecretBindings::is_empty")]
    pub secrets: SecretBindings,

    #[serde(default = "default_vcpus")]
    pub vcpus: u8,

    #[serde(default = "default_memory_mib")]
    pub memory_mib: u32,

    #[serde(default = "default_writable_mib")]
    pub writable_mib: u32,

    // As `--gpu` takes it, such as `any` or `h100-80gb:2`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<String>,

    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

// What a step made, which a project keeps by the step's key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StepImage {
    pub key: ContentDigest,

    pub image: ContentDigest,
}

// Where what a step made is kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StepTarget {
    // A digest of the image that the step starts from and of all that it does,
    // so equal steps have one key.
    pub key: ContentDigest,

    // Whether the projects below go on from it too.
    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,
}

// Saves the changes of the sandbox that a step ran in. The image keeps the
// command, the working directory, and the user of the one below.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CommitStepRequest {
    pub step: StepTarget,

    // What ran, for the image's history.
    pub script: String,
}

impl Validate for CommitStepRequest {
    fn validate(&self) -> Result<()> {
        validate_script(&self.script)
    }
}

impl Validate for Steps {
    fn validate(&self) -> Result<()> {
        validate_steps(&self.steps)
    }
}

impl Validate for Step {
    fn validate(&self) -> Result<()> {
        validate_script(&self.run)?;
        if self.inputs.len() > MAX_INPUT_PATTERNS {
            return Err(Error::invalid(format!(
                "`inputs` takes at most {MAX_INPUT_PATTERNS} patterns"
            )));
        }

        for pattern in &self.inputs {
            let path = Path::new(pattern);
            if pattern.is_empty()
                || path.is_absolute()
                || path.components().any(|part| part.as_os_str() == "..")
            {
                return Err(Error::invalid(format!(
                    "input {pattern:?} must be a relative path that stays beside the file"
                )));
            }
        }

        self.egress.validate()?;
        validate_secret_bindings(&self.secrets, &Default::default())?;
        if self.vcpus == 0 || self.memory_mib == 0 || self.writable_mib == 0 || self.timeout_ms == 0
        {
            return Err(Error::invalid(
                "`vcpus`, `memory_mib`, `writable_mib`, and `timeout_ms` are positive",
            ));
        }

        self.gpu_request()?;
        Ok(())
    }
}

impl Step {
    pub fn gpu_request(&self) -> Result<Option<gpu::Request>> {
        self.gpu.as_deref().map(str::parse).transpose()
    }

    // What the step makes depends on the image it starts from, its script, and
    // the files it reads; its resources, egress, and secrets don't change that.
    // `inputs` are the files' paths relative to the steps' directory, sorted,
    // with their contents' digests.
    pub fn key(&self, previous: &str, inputs: &[(String, ContentDigest)]) -> ContentDigest {
        let inputs: Vec<(&str, &str)> = inputs
            .iter()
            .map(|(path, digest)| (path.as_str(), digest.hex()))
            .collect();
        let canonical = serde_json::json!([previous, self.run, inputs]).to_string();
        ContentDigest::of(canonical.as_bytes())
    }
}

pub(crate) fn validate_steps(steps: &[Step]) -> Result<()> {
    if steps.len() > MAX_STEPS {
        return Err(Error::invalid(format!(
            "an image takes at most {MAX_STEPS} steps"
        )));
    }

    for (index, step) in steps.iter().enumerate() {
        step.validate().map_err(|error| {
            Error::invalid(format!("invalid step {}", index + 1)).with_source(error)
        })?;
    }
    Ok(())
}

fn validate_script(script: &str) -> Result<()> {
    if script.trim().is_empty() || len_u64(script.len()) > MAX_SCRIPT_BYTES {
        return Err(Error::invalid(format!(
            "a step takes a script of 1 to {MAX_SCRIPT_BYTES} bytes"
        )));
    }
    Ok(())
}

fn default_egress() -> Egress {
    Egress::Public
}

fn default_vcpus() -> u8 {
    DEFAULT_VCPUS
}

fn default_memory_mib() -> u32 {
    DEFAULT_MEMORY_MIB
}

fn default_writable_mib() -> u32 {
    DEFAULT_WRITABLE_MIB
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn parse(text: &str) -> Result<Steps> {
        let steps: Steps = toml::from_str(text)?;
        steps.validate()?;
        Ok(steps)
    }

    #[test]
    fn test_steps_refuse_escaping_inputs() {
        for inputs in [r#"["../secret"]"#, r#"["/etc/passwd"]"#, r#"[""]"#] {
            let text = format!("[[steps]]\nrun = \"true\"\ninputs = {inputs}\n");
            assert!(parse(&text).is_err(), "{inputs}");
        }
    }
}
