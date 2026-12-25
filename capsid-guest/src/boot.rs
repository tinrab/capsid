use std::fs;

use capsid_protocol::boot::BootConfig;

use crate::Result;

const KERNEL_COMMAND_LINE: &str = "/proc/cmdline";

fn kernel_command_line() -> Result<String> {
    Ok(fs::read_to_string(KERNEL_COMMAND_LINE)?)
}

pub fn load() -> Result<BootConfig> {
    Ok(BootConfig::from_kernel_command_line(
        &kernel_command_line()?
    )?)
}

pub fn kernel_argument(name: &str) -> Result<Option<String>> {
    Ok(argument(&kernel_command_line()?, name).map(str::to_owned))
}

fn argument<'a>(command_line: &'a str, name: &str) -> Option<&'a str> {
    command_line.split_whitespace().find_map(|word| {
        word.strip_prefix(name)
            .and_then(|value| value.strip_prefix('='))
    })
}
