use std::collections::BTreeMap;

use cell_oci_spec::image::ImageConfiguration;
use cell_protocol::image::ImageDefaults;

use crate::{Result, error::invalid};

const MAX_ARGUMENTS: usize = 128;

const MAX_ARGUMENT_BYTES: usize = 4096;

const MAX_VARIABLES: usize = 128;

const MAX_VARIABLE_NAME_BYTES: usize = 128;

const MAX_VARIABLE_VALUE_BYTES: usize = 4096;

const MAX_USER_BYTES: usize = 256;

const MAX_SIGNAL_BYTES: usize = 32;

const MAX_ENCODED_BYTES: usize = 32 * 1024;

pub fn image_defaults(configuration: &ImageConfiguration) -> Result<ImageDefaults> {
    let config = configuration.config.clone().unwrap_or_default();
    let defaults = ImageDefaults {
        entrypoint: config.entrypoint.unwrap_or_default(),
        command: config.cmd.unwrap_or_default(),
        environment: environment(config.env.as_deref().unwrap_or_default())?,
        working_directory: nonempty(config.working_dir, "/"),
        user: nonempty(config.user, "0"),
        stop_signal: nonempty(config.stop_signal, "SIGTERM"),
    };
    if defaults.entrypoint.len() + defaults.command.len() > MAX_ARGUMENTS
        || defaults
            .entrypoint
            .iter()
            .chain(&defaults.command)
            .any(|value| value.len() > MAX_ARGUMENT_BYTES || value.contains('\0'))
        || !defaults.working_directory.starts_with('/')
        || defaults.working_directory.contains('\0')
        || defaults.user.contains('\0')
        || defaults.user.len() > MAX_USER_BYTES
        || defaults.stop_signal.contains('\0')
        || defaults.stop_signal.len() > MAX_SIGNAL_BYTES
        || serde_json::to_vec(&defaults)?.len() > MAX_ENCODED_BYTES
    {
        return Err(invalid("image process defaults exceed supported limits"));
    }
    Ok(defaults)
}

fn environment(assignments: &[String]) -> Result<BTreeMap<String, String>> {
    let mut environment = BTreeMap::new();
    for assignment in assignments {
        let (key, value) = assignment
            .split_once('=')
            .ok_or_else(|| invalid("environment entry has no '='"))?;
        if key.is_empty()
            || key.len() > MAX_VARIABLE_NAME_BYTES
            || assignment.contains('\0')
            || value.len() > MAX_VARIABLE_VALUE_BYTES
        {
            return Err(invalid("invalid environment assignment"));
        }

        environment.insert(key.to_owned(), value.to_owned());
    }

    if environment.len() > MAX_VARIABLES {
        return Err(invalid("image process defaults exceed supported limits"));
    }
    Ok(environment)
}

fn nonempty(value: Option<String>, fallback: &str) -> String {
    value
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| fallback.to_owned())
}
