pub mod files;
pub mod transfer;

use capsid_model::{InstanceSpec, RunSpec, template::Template};

use capsid_artifact::image::{PreparedImage, resolve_run};
use capsid_error::{Error, Result};

pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;

pub fn resolve(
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
