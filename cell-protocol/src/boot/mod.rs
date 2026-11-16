use std::{
    io,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

pub const KERNEL_ARGUMENT: &str = "cell.boot";

pub const CONTAINER_CHANNEL: &str = "/.cell/channel";

pub const CONTAINER_DATA: &str = "/.cell/data";

pub const EGRESS_PORT: u32 = 1035;

pub const PROBE_PORT: u32 = 1037;

pub const CONTAINER_PROXY: &str = "127.0.0.1:3128";

pub const BOOT_FILE: &str = "boot.json";

const MAX_ATTEMPT: usize = 128;

const MAX_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    Vm,

    Container,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    Application,

    Files,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Network {
    Isolated,

    Egress,

    Private,
}

impl Network {
    pub fn name(self) -> &'static str {
        match self {
            Self::Isolated => "isolated",
            Self::Egress => "egress",
            Self::Private => "private",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootConfig {
    pub attempt: String,

    pub platform: Platform,

    pub purpose: Purpose,

    pub fresh_template: bool,

    pub network: Network,

    pub tcp_ports: Vec<u16>,
}

impl BootConfig {
    pub fn kernel_argument(&self) -> io::Result<String> {
        let json = serde_json::to_vec(self).map_err(io::Error::other)?;
        let mut argument = format!("{KERNEL_ARGUMENT}=");
        for byte in json {
            argument.push_str(&format!("{byte:02x}"));
        }
        Ok(argument)
    }

    pub fn from_kernel_command_line(cmdline: &str) -> io::Result<Self> {
        let prefix = format!("{KERNEL_ARGUMENT}=");
        let encoded = cmdline
            .split_whitespace()
            .find_map(|argument| argument.strip_prefix(&prefix))
            .ok_or_else(|| io::Error::other("missing boot configuration"))?;
        if encoded.len() % 2 != 0 || encoded.len() > 2 * MAX_BYTES {
            return Err(io::Error::other("invalid boot configuration encoding"));
        }

        let bytes = (0..encoded.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&encoded[index..index + 2], 16))
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        Self::decode(&bytes)
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > MAX_BYTES {
            return Err(io::Error::other("boot configuration is too large"));
        }

        let config: Self = serde_json::from_slice(bytes).map_err(io::Error::other)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> io::Result<()> {
        if self.attempt.is_empty()
            || self.attempt.len() > MAX_ATTEMPT
            || !self
                .attempt
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(io::Error::other("invalid boot attempt identity"));
        }

        if self.tcp_ports.contains(&0) {
            return Err(io::Error::other("invalid boot TCP port"));
        }
        Ok(())
    }
}

pub fn guest_socket(channel: &Path, port: u32) -> PathBuf {
    channel.join(format!("g{port}"))
}

pub fn host_socket(channel: &Path, port: u32) -> PathBuf {
    channel.join(format!("h{port}"))
}

#[cfg(test)]
mod tests;
