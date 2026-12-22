use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{
    is_default, named_enum, range,
    units::{DAY_MS, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};

use crate::{Error, ExecOverrides, Probe, Result, name::NameRule, validate_process_input};

pub const DEFAULT_STOP_GRACE_MS: u64 = 2 * SECOND_MS;

pub const MAX_STOP_GRACE_MS: u64 = 5 * MINUTE_MS;

const MAX_INIT_STEPS: usize = 8;

const MAX_SIDECARS: usize = 8;

const MAX_STEP_TIMEOUT_MS: u64 = DAY_MS;

const COMMAND_NAME: NameRule = NameRule::dns_label("the name of an init step or a sidecar");

// A command that the agent runs in the application's root, with the
// application's environment, user, and working directory where it names none of
// its own.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
}

impl Command {
    pub fn new(argv: Vec<String>) -> Self {
        Self {
            argv,
            ..Self::default()
        }
    }

    pub fn overrides(&self) -> ExecOverrides {
        ExecOverrides {
            user: self.user.clone(),
            working_directory: self.working_directory.clone(),
            environment: self.environment.clone(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_command(&self.argv, &self.overrides())
    }
}

// A command the agent runs to completion before the application starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InitStep {
    pub name: String,

    #[serde(flatten)]
    pub command: Command,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl InitStep {
    fn validate(&self) -> Result<()> {
        self.command.validate()?;
        if let Some(timeout) = self.timeout_ms {
            range::check("timeout_ms", timeout, 1..=MAX_STEP_TIMEOUT_MS)?;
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

    #[serde(flatten)]
    pub command: Command,

    // The application starts once this check passes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Probe>,
}

impl Sidecar {
    fn validate(&self) -> Result<()> {
        self.command.validate()?;
        if let Some(probe) = &self.readiness {
            probe.validate()?;
        }
        Ok(())
    }
}

named_enum! {
    // What holds the application back once the launch is accepted.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LifecyclePhase"))]
    pub enum Phase {
        Init = "init",
        Sidecars = "sidecars",
    }
}

// What the host learns about a sidecar on each status poll.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SidecarStatus {
    pub name: String,

    pub running: bool,

    pub ready: bool,

    #[serde(default, skip_serializing_if = "is_default")]
    pub restarts: u32,
}

pub(crate) fn validate(
    init: &[InitStep],
    sidecars: &[Sidecar],
    pre_stop: &[String],
    stop_grace_ms: u64,
) -> Result<()> {
    if init.len() > MAX_INIT_STEPS || sidecars.len() > MAX_SIDECARS {
        return Err(Error::invalid(format!(
            "an instance takes at most {MAX_INIT_STEPS} init steps and {MAX_SIDECARS} sidecars"
        )));
    }

    let mut names = BTreeSet::new();
    for name in init
        .iter()
        .map(|step| &step.name)
        .chain(sidecars.iter().map(|sidecar| &sidecar.name))
    {
        COMMAND_NAME.validate(name)?;
        if !names.insert(name) {
            return Err(Error::invalid(format!(
                "two init steps or sidecars are named {name}"
            )));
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

    range::check("stop_grace_ms", stop_grace_ms, 0..=MAX_STOP_GRACE_MS)?;
    Ok(())
}

fn validate_command(argv: &[String], overrides: &ExecOverrides) -> Result<()> {
    if argv.first().is_none_or(String::is_empty) {
        return Err(Error::invalid(
            "init steps, sidecars, actions, and the pre-stop hook need a command",
        ));
    }

    validate_process_input(argv, &overrides.environment)?;
    overrides.validate()
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn step(name: &str) -> InitStep {
        InitStep {
            name: name.to_owned(),
            command: Command::new(vec!["/bin/true".to_owned()]),
            timeout_ms: None,
        }
    }

    fn sidecar(name: &str) -> Sidecar {
        Sidecar {
            name: name.to_owned(),
            command: Command::new(vec!["/bin/sleep".to_owned(), "60".to_owned()]),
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
        empty.command.argv.clear();
        assert!(validate(&[empty], &[], &[], 0).is_err());
        let mut forever = step("forever");
        forever.timeout_ms = Some(0);
        assert!(validate(&[forever], &[], &[], 0).is_err());
        let mut relative = sidecar("relative");
        relative.command.working_directory = Some("relative".to_owned());
        assert!(validate(&[], &[relative], &[], 0).is_err());
        assert!(validate(&[], &[], &[String::new()], 0).is_err());
        assert!(validate(&[], &[], &[], MAX_STOP_GRACE_MS + 1).is_err());
    }

    #[test]
    fn test_a_step_and_its_command_share_one_table() -> Result {
        let written = serde_json::json!({
            "name": "migrate", "argv": ["/app/migrate"], "user": "1000", "timeout_ms": 60_000
        });
        let step: InitStep = serde_json::from_value(written.clone())?;
        assert_eq!(step.command.user.as_deref(), Some("1000"));
        assert_eq!(serde_json::to_value(&step)?, written);
        let mut unknown = written;
        unknown["typo"] = true.into();
        assert!(serde_json::from_value::<InitStep>(unknown).is_err());
        Ok(())
    }
}
