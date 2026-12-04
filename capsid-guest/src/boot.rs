use std::fs;

use capsid_protocol::boot::BootConfig;
use uuid::Uuid;

use crate::{Error, Result};

const KERNEL_COMMAND_LINE: &str = "/proc/cmdline";

const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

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

// The kernel's identity for this boot, which changes on every restart.
pub fn boot_id() -> Result<Uuid> {
    Uuid::parse_str(fs::read_to_string(BOOT_ID)?.trim())
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or(Error::Corrupt("invalid kernel boot ID"))
}

fn argument<'a>(command_line: &'a str, name: &str) -> Option<&'a str> {
    command_line.split_whitespace().find_map(|word| {
        word.strip_prefix(name)
            .and_then(|value| value.strip_prefix('='))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_kernel_arguments_match_whole_names() {
        let line = "console=ttyS0 capsid.builderx=1 capsid.builder=attempt init=/init";
        assert_eq!(argument(line, "capsid.builder"), Some("attempt"));
        assert_eq!(argument(line, "capsid.missing"), None);
    }
}
