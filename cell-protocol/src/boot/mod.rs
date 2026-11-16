use std::path::{Path, PathBuf};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub const KERNEL_ARGUMENT: &str = "cell.boot";

pub const CONTAINER_CHANNEL: &str = "/.cell/channel";

pub const CONTAINER_DATA: &str = "/.cell/data";

pub const CONTAINER_PROXY: &str = "127.0.0.1:3128";

pub const BOOT_FILE: &str = "boot.json";

const MAX_ATTEMPT_BYTES: usize = 128;

const MAX_CONFIG_BYTES: usize = 4096;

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
    pub fn kernel_argument(&self) -> Result<String> {
        let json = serde_json::to_vec(self)?;
        Ok(format!(
            "{KERNEL_ARGUMENT}={}",
            URL_SAFE_NO_PAD.encode(json)
        ))
    }

    pub fn from_kernel_command_line(cmdline: &str) -> Result<Self> {
        let prefix = format!("{KERNEL_ARGUMENT}=");
        let encoded = cmdline
            .split_whitespace()
            .find_map(|argument| argument.strip_prefix(&prefix))
            .ok_or(Error::Invalid("missing boot configuration"))?;
        if encoded.len() > MAX_CONFIG_BYTES.div_ceil(3) * 4 {
            return Err(Error::Invalid("boot configuration is too large"));
        }
        Self::decode(&URL_SAFE_NO_PAD.decode(encoded)?)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_CONFIG_BYTES {
            return Err(Error::Invalid("boot configuration is too large"));
        }

        let config: Self = serde_json::from_slice(bytes)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.attempt.is_empty()
            || self.attempt.len() > MAX_ATTEMPT_BYTES
            || !self
                .attempt
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(Error::Invalid("invalid boot attempt identity"));
        }

        if self.tcp_ports.contains(&0) {
            return Err(Error::Invalid("invalid boot TCP port"));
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
