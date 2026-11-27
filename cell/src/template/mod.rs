pub(crate) mod controller;
pub(crate) mod files;

use cell_model::{InstanceSpec, RunSpec, template::Template};
pub(crate) use controller::Controller;

use crate::{
    error::{Error, Result},
    image::{PreparedImage, resolve_run},
};

pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;

pub(crate) fn resolve(
    template: &Template,
    input: &RunSpec,
    image: &PreparedImage,
) -> Result<InstanceSpec> {
    if input.launch.resources.writable_mib != template.writable_mib {
        return Err(Error::invalid(format!(
            "template private disk requires --writable-mib {}; resizing is unsupported",
            template.writable_mib
        )));
    }

    let defaults = cell_protocol::image::ImageDefaults {
        entrypoint: Vec::new(),
        command: template.defaults.argv.clone(),
        environment: image.env.clone(),
        working_directory: template.defaults.process.working_directory.clone(),
        user: template.defaults.process.user.clone(),
        stop_signal: template.defaults.process.stop_signal.number().to_string(),
    };
    Ok(resolve_run(input, &template.image, &defaults)?)
}

pub(crate) fn validate_source(spec: &InstanceSpec) -> Result<()> {
    if !spec.mounts.is_empty()
        || !spec.workspaces.is_empty()
        || spec.private_network.is_some()
        || !spec.secret_environment.is_empty()
        || !spec.restart.is_never()
        || spec.auto_remove
    {
        return Err(Error::invalid(
            "template capture requires a local standalone sandbox without managed secrets, external storage, private-network membership, automatic restart, or automatic removal",
        ));
    }
    Ok(())
}
