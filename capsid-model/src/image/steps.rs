use std::path::Path;

use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Error, Result, gpu,
    secrets::{SecretBindings, validate_secret_bindings},
};

pub const MAX_STEPS: usize = 64;

pub const MAX_SCRIPT_BYTES: usize = 64 * 1024;

// Patterns per step; each may match many files.
pub const MAX_INPUT_PATTERNS: usize = 64;

pub const MAX_INPUT_FILES: usize = 4096;

// The name of the image a step makes, from its key.
pub const STEP_PREFIX: &str = "step-";

const DEFAULT_VCPUS: u8 = 2;

const DEFAULT_MEMORY_MIB: u32 = 2048;

const DEFAULT_WRITABLE_MIB: u32 = 16 * 1024;

const DEFAULT_TIMEOUT_S: u64 = 30 * 60;

// Scripts that run one after another on a base image, each saved as an image.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Steps {
    #[serde(default)]
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    #[serde(default = "public")]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "SecretBindings::is_empty")]
    pub secrets: SecretBindings,

    #[serde(default = "default_vcpus")]
    pub cpus: u8,

    #[serde(default = "default_memory_mib")]
    pub memory_mib: u32,

    #[serde(default = "default_writable_mib")]
    pub writable_mib: u32,

    // As `--gpu` takes it, such as `any` or `h100-80gb:2`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<String>,

    #[serde(default = "default_timeout_s")]
    pub timeout_s: u64,
}

impl Steps {
    pub fn parse(text: &str) -> Result<Self> {
        let steps: Self = toml::from_str(text)
            .map_err(|error| Error::invalid(error.to_string().trim_end().to_owned()))?;
        steps.validate()?;
        Ok(steps)
    }

    pub fn validate(&self) -> Result<()> {
        if self.steps.len() > MAX_STEPS {
            return Err(Error::invalid(format!(
                "an image takes at most {MAX_STEPS} steps"
            )));
        }

        for (index, step) in self.steps.iter().enumerate() {
            step.validate()
                .map_err(|error| Error::invalid(format!("step {}: {error}", index + 1)))?;
        }
        Ok(())
    }
}

impl Step {
    pub fn validate(&self) -> Result<()> {
        if self.run.trim().is_empty() || self.run.len() > MAX_SCRIPT_BYTES {
            return Err(Error::invalid(format!(
                "`run` takes a script of 1 to {MAX_SCRIPT_BYTES} bytes"
            )));
        }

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

        validate_secret_bindings(&self.secrets, &Default::default())?;
        if self.cpus == 0 || self.memory_mib == 0 || self.writable_mib == 0 || self.timeout_s == 0 {
            return Err(Error::invalid(
                "`cpus`, `memory_mib`, `writable_mib`, and `timeout_s` are positive",
            ));
        }

        self.gpu_request()?;
        Ok(())
    }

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

pub fn step_image(key: &ContentDigest) -> String {
    format!("{STEP_PREFIX}{}", key.hex())
}

fn public() -> EgressPolicy {
    EgressPolicy::Public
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

fn default_timeout_s() -> u64 {
    DEFAULT_TIMEOUT_S
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_steps_parse_with_defaults_and_refuse_escaping_inputs() -> Result {
        let steps = Steps::parse(
            r#"
            [[steps]]
            run = "apt-get install -y ffmpeg"

            [[steps]]
            run = "pip install -r requirements.txt"
            inputs = ["requirements.txt"]
            secrets = { TOKEN = "pypi" }
            egress = "none"
            "#,
        )?;
        assert_eq!(steps.steps.len(), 2);
        assert_eq!(steps.steps[0].egress, EgressPolicy::Public);
        assert_eq!(steps.steps[0].cpus, DEFAULT_VCPUS);
        assert_eq!(steps.steps[1].egress, EgressPolicy::None);
        assert_eq!(steps.steps[1].secrets["TOKEN"].secret, "pypi");

        for inputs in [r#"["../secret"]"#, r#"["/etc/passwd"]"#, r#"[""]"#] {
            let text = format!("[[steps]]\nrun = \"true\"\ninputs = {inputs}\n");
            assert!(Steps::parse(&text).is_err(), "{inputs}");
        }

        assert!(Steps::parse("[[steps]]\nrun = \" \"\n").is_err());
        assert!(Steps::parse("[[steps]]\nrun = \"true\"\ngpu = \"any:x\"\n").is_err());
        assert!(Steps::parse("[[steps]]\nrun = \"true\"\nshell = \"bash\"\n").is_err());
        Ok(())
    }

    #[test]
    fn test_a_step_key_follows_the_previous_key_the_script_and_the_inputs_only() -> Result {
        let mut step = Steps::parse("[[steps]]\nrun = \"make\"\n")?.steps.remove(0);
        let inputs = vec![("Makefile".to_owned(), ContentDigest::of(b"all:"))];
        let key = step.key("base", &inputs);
        assert_eq!(key, step.key("base", &inputs));
        assert_ne!(key, step.key("other", &inputs));
        assert_ne!(key, step.key("base", &[]));
        let changed = vec![("Makefile".to_owned(), ContentDigest::of(b"all: x"))];
        assert_ne!(key, step.key("base", &changed));

        step.cpus = 8;
        step.egress = EgressPolicy::None;
        assert_eq!(key, step.key("base", &inputs));
        step.run = "make all".to_owned();
        assert_ne!(key, step.key("base", &inputs));
        Ok(())
    }
}
