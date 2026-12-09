use std::path::Path;

use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::Instance;
use capsid_runtime::Channel;

use crate::SupervisorConfig;

// The configuration of the supervisor that runs the instance's current
// attempt on this host.
pub fn supervisor_config(root: &Path, instance: &Instance) -> Result<SupervisorConfig> {
    let config: SupervisorConfig =
        capsid_host::read_json(&root.attempt(instance.attempt).supervisor())?;
    if config.instance != instance.id || config.attempt != instance.attempt {
        return Err(Error::conflict("the instance's attempt changed"));
    }
    Ok(config)
}

// The guest channel of the instance's current attempt on this host.
pub fn local_channel(root: &Path, instance: &Instance) -> Result<Channel> {
    let config = supervisor_config(root, instance)?;
    Ok(Channel::of(root, &config.launch()))
}
