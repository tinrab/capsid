use std::collections::BTreeMap;

use capsid_core::units::{KIB, bytes_usize};
use capsid_oci_spec::image::ImageConfiguration;
use capsid_protocol::{
    MAX_ARG_BYTES, MAX_ARGS, MAX_ENVIRONMENT, MAX_ENVIRONMENT_NAME_BYTES,
    MAX_ENVIRONMENT_VALUE_BYTES, MAX_USER_BYTES, image::ImageDefaults, path,
};

use crate::{Error, Result};

const MAX_SIGNAL_BYTES: usize = 32;

const MAX_ENCODED_BYTES: usize = bytes_usize(32 * KIB);

pub(crate) fn image_defaults(configuration: &ImageConfiguration) -> Result<ImageDefaults> {
    let config = configuration.config.clone().unwrap_or_default();
    let defaults = ImageDefaults {
        entrypoint: config.entrypoint.unwrap_or_default(),
        command: config.cmd.unwrap_or_default(),
        environment: environment(config.env.as_deref().unwrap_or_default())?,
        working_directory: nonempty(config.working_dir, "/"),
        user: nonempty(config.user, "0"),
        stop_signal: nonempty(config.stop_signal, "SIGTERM"),
    };
    if defaults.entrypoint.len() + defaults.command.len() > MAX_ARGS
        || defaults
            .entrypoint
            .iter()
            .chain(&defaults.command)
            .any(|value| value.len() > MAX_ARG_BYTES || value.contains('\0'))
        || !path::is_absolute(defaults.working_directory.as_bytes())
        || defaults.user.contains('\0')
        || defaults.user.len() > MAX_USER_BYTES
        || defaults.stop_signal.contains('\0')
        || defaults.stop_signal.len() > MAX_SIGNAL_BYTES
        || serde_json::to_vec(&defaults)?.len() > MAX_ENCODED_BYTES
    {
        return Err(Error::invalid(
            "image process defaults exceed supported limits",
        ));
    }
    Ok(defaults)
}

fn environment(assignments: &[String]) -> Result<BTreeMap<String, String>> {
    let mut environment = BTreeMap::new();
    for assignment in assignments {
        let (key, value) = assignment
            .split_once('=')
            .ok_or_else(|| Error::invalid("environment entry has no '='"))?;
        if key.is_empty()
            || key.len() > MAX_ENVIRONMENT_NAME_BYTES
            || assignment.contains('\0')
            || value.len() > MAX_ENVIRONMENT_VALUE_BYTES
        {
            return Err(Error::invalid("invalid environment assignment"));
        }

        environment.insert(key.to_owned(), value.to_owned());
    }

    if environment.len() > MAX_ENVIRONMENT {
        return Err(Error::invalid(
            "image process defaults exceed supported limits",
        ));
    }
    Ok(environment)
}

fn nonempty(value: Option<String>, fallback: &str) -> String {
    value
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| fallback.to_owned())
}
