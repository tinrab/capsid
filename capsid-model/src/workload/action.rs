use std::collections::BTreeMap;

use capsid_protocol::{ExecOverrides, GuestResult, validate_process_input};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, RequestId, Validate,
    error::{Error, Result},
};

pub const MAX_ACTIONS: usize = 16;

// A command a manifest declares, which a role with `workload.act` may run in a
// replica without being able to run anything else there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionSpec {
    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,
}

impl ActionSpec {
    pub fn overrides(&self) -> ExecOverrides {
        ExecOverrides {
            user: self.user.clone(),
            working_directory: self.working_directory.clone(),
            environment: self.environment.clone(),
        }
    }
}

impl Validate for ActionSpec {
    fn validate(&self) -> Result<()> {
        if self.argv.is_empty() {
            return Err(Error::invalid("an action needs a command"));
        }

        validate_process_input(&self.argv, &self.environment)?;
        self.overrides().validate()?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionRequest {
    pub request_id: RequestId,

    // The replica to run in; the lowest ready ordinal when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,
}

// Where an action started, which its status reads name.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionStarted {
    pub ordinal: u16,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub result: GuestResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionStatusQuery {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    #[serde(default)]
    pub wait_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_an_action_needs_a_command_and_valid_overrides() {
        let action = ActionSpec {
            argv: vec!["/bin/backup".into()],
            user: Some("1000:1000".into()),
            working_directory: Some("/srv".into()),
            environment: BTreeMap::new(),
        };
        assert!(action.validate().is_ok());
        assert!(
            ActionSpec {
                argv: Vec::new(),
                ..action.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            ActionSpec {
                working_directory: Some("srv".into()),
                ..action
            }
            .validate()
            .is_err()
        );
    }
}
