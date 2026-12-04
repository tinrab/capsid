pub(crate) mod controller;
pub(crate) mod files;
pub(crate) mod transfer;

use capsid_model::{InstanceSpec, RunSpec, template::Template};
pub(crate) use controller::Controller;

use capsid_error::{Error, Result};
use capsid_artifact::image::{PreparedImage, resolve_run};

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

    let defaults = capsid_protocol::image::ImageDefaults {
        entrypoint: Vec::new(),
        command: template.defaults.argv.clone(),
        environment: image.env.clone(),
        working_directory: template.defaults.process.working_directory.clone(),
        user: template.defaults.process.user.clone(),
        stop_signal: template.defaults.process.stop_signal.number().to_string(),
    };
    Ok(resolve_run(input, &template.image, &defaults)?)
}
