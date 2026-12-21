use std::collections::{BTreeMap, BTreeSet};

use capsid_core::units::DAY_MS;
use serde::{Deserialize, Serialize};

use crate::{Error, ExecOverrides, Probe, Result, validate_process_input};

pub const DEFAULT_STOP_GRACE_MS: u64 = 2_000;

pub const MAX_STOP_GRACE_MS: u64 = 300_000;

const MAX_INIT_STEPS: usize = 8;

const MAX_SIDECARS: usize = 8;

const MAX_STEP_TIMEOUT_MS: u64 = DAY_MS;

const MAX_NAME_BYTES: usize = 63;

// A command the agent runs to completion before the application starts, with
// the application's environment, user, and working directory where it names
// none of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InitStep {
    pub name: String,

    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl InitStep {
    pub fn overrides(&self) -> ExecOverrides {
        ExecOverrides {
            user: self.user.clone(),
            working_directory: self.working_directory.clone(),
            environment: self.environment.clone(),
        }
    }

    fn validate(&self) -> Result<()> {
        validate_command(&self.argv, &self.overrides())?;
        if self
            .timeout_ms
            .is_some_and(|timeout| timeout == 0 || timeout > MAX_STEP_TIMEOUT_MS)
        {
            return Err(Error::invalid(
                "an init step's timeout is between 1 ms and 24 hours",
            ));
        }
        Ok(())
    }
}

// A process that runs beside the application for as long as the attempt
// does; the agent starts it again when it exits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Sidecar {
    pub name: String,

    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,

    // The application starts once this check passes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Probe>,
}

impl Sidecar {
    pub fn overrides(&self) -> ExecOverrides {
        ExecOverrides {
            user: self.user.clone(),
            working_directory: self.working_directory.clone(),
            environment: self.environment.clone(),
        }
    }

    fn validate(&self) -> Result<()> {
        validate_command(&self.argv, &self.overrides())?;
        if let Some(probe) = &self.readiness {
            probe.validate()?;
        }
        Ok(())
    }
}

// What holds the application back once the launch is accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Init,

    Sidecars,
}

// What the host learns about a sidecar on each status poll.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SidecarStatus {
    pub name: String,

    pub running: bool,

    pub ready: bool,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub restarts: u32,
}

pub(crate) fn validate(
    init: &[InitStep],
    sidecars: &[Sidecar],
    pre_stop: &[String],
    stop_grace_ms: u64,
) -> Result<()> {
    if init.len() > MAX_INIT_STEPS || sidecars.len() > MAX_SIDECARS {
        return Err(Error::invalid(
            "an instance takes at most 8 init steps and 8 sidecars",
        ));
    }

    let mut names = BTreeSet::new();
    for name in init
        .iter()
        .map(|step| &step.name)
        .chain(sidecars.iter().map(|sidecar| &sidecar.name))
    {
        if !valid_name(name) || !names.insert(name) {
            return Err(Error::invalid(
                "init steps and sidecars need distinct names of lowercase letters, digits, and hyphens",
            ));
        }
    }

    for step in init {
        step.validate()?;
    }

    for sidecar in sidecars {
        sidecar.validate()?;
    }

    if !pre_stop.is_empty() {
        validate_command(pre_stop, &ExecOverrides::default())?;
    }

    if stop_grace_ms > MAX_STOP_GRACE_MS {
        return Err(Error::invalid("the stop grace is at most 5 minutes"));
    }
    Ok(())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn validate_command(argv: &[String], overrides: &ExecOverrides) -> Result<()> {
    if argv.first().is_none_or(String::is_empty) {
        return Err(Error::invalid(
            "init steps, sidecars, and the pre-stop hook need a command",
        ));
    }

    validate_process_input(argv, &overrides.environment)?;
    overrides.validate()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(name: &str) -> InitStep {
        InitStep {
            name: name.to_owned(),
            argv: vec!["/bin/true".to_owned()],
            environment: BTreeMap::new(),
            user: None,
            working_directory: None,
            timeout_ms: None,
        }
    }

    fn sidecar(name: &str) -> Sidecar {
        Sidecar {
            name: name.to_owned(),
            argv: vec!["/bin/sleep".to_owned(), "60".to_owned()],
            environment: BTreeMap::new(),
            user: None,
            working_directory: None,
            readiness: None,
        }
    }

    #[test]
    fn test_validates_names_commands_counts_and_the_grace() {
        assert!(validate(&[step("migrate")], &[sidecar("proxy")], &[], 0).is_ok());
        for name in ["", "Upper", "-lead", "trail-", "under_score"] {
            assert!(validate(&[step(name)], &[], &[], 0).is_err(), "{name:?}");
        }
        assert!(validate(&[step("same")], &[sidecar("same")], &[], 0).is_err());
        let steps: Vec<_> = (0..=MAX_INIT_STEPS)
            .map(|index| step(&format!("step-{index}")))
            .collect();
        assert!(validate(&steps, &[], &[], 0).is_err());
        let mut empty = step("empty");
        empty.argv.clear();
        assert!(validate(&[empty], &[], &[], 0).is_err());
        let mut forever = step("forever");
        forever.timeout_ms = Some(0);
        assert!(validate(&[forever], &[], &[], 0).is_err());
        let mut relative = sidecar("relative");
        relative.working_directory = Some("relative".to_owned());
        assert!(validate(&[], &[relative], &[], 0).is_err());
        assert!(validate(&[], &[], &[String::new()], 0).is_err());
        assert!(validate(&[], &[], &[], MAX_STOP_GRACE_MS + 1).is_err());
    }
}
