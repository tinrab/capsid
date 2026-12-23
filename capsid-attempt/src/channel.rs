use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::Instance;
use capsid_runtime::Channel;

use crate::SupervisorConfig;

// The guest channel of the instance's current attempt on this host.
pub fn local_channel(root: &StateRoot, instance: &Instance) -> Result<Channel> {
    let config = SupervisorConfig::load(root, instance.attempt)?;
    if config.instance != instance.id {
        return Err(Error::conflict("the instance's attempt changed"));
    }
    Ok(Channel::of(root, &config.launch()))
}
