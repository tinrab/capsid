//! What the host tells a guest agent before it starts.
//!
//! A VM receives the configuration as one kernel argument; a container reads it
//! from a file in its channel directory.

use std::{
    io,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

/// Kernel argument carrying the hex-encoded configuration.
pub const KERNEL_ARGUMENT: &str = "cell.boot";
/// Channel directory inside a container: guest sockets and the boot file.
pub const CONTAINER_CHANNEL: &str = "/.cell/channel";
/// Agent state directory inside a container, kept across the instance's attempts.
pub const CONTAINER_DATA: &str = "/.cell/data";
/// Guest-to-host channel port of a container's restricted egress proxy.
pub const EGRESS_PORT: u32 = 1035;
/// Channel port of a runtime probe, in both directions.
pub const PROBE_PORT: u32 = 1037;
/// Where a container's application reaches the restricted egress proxy.
pub const CONTAINER_PROXY: &str = "127.0.0.1:3128";
/// Boot file name inside the channel directory.
pub const BOOT_FILE: &str = "boot.json";
/// Longest accepted attempt identity.
const MAX_ATTEMPT: usize = 128;
/// Largest accepted encoded configuration.
const MAX_BYTES: usize = 4096;

/// Where the agent runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    /// PID 1 of a microVM, with the application below `/run/app` and vsock to the host.
    Vm,
    /// PID 1 of a container, with the application at `/` and Unix sockets to the host.
    Container,
}

/// Why the guest boots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    /// Run the instance's application.
    Application,
    /// Serve bounded file operations on a stopped instance's storage.
    Files,
}

/// How the guest's network interface is configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Network {
    /// No interface beyond loopback.
    Isolated,
    /// A default route through the host gateway, for public or restricted egress.
    Egress,
    /// A route to private service addresses only.
    Private,
}

impl Network {
    /// The name the VM init script matches on.
    pub fn name(self) -> &'static str {
        match self {
            Self::Isolated => "isolated",
            Self::Egress => "egress",
            Self::Private => "private",
        }
    }
}

/// One boot's immutable configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootConfig {
    /// Boot attempt identity that every host request must carry.
    pub attempt: String,
    /// Where the agent runs.
    pub platform: Platform,
    /// Why the guest boots.
    pub purpose: Purpose,
    /// Discard identity and copy state cloned from a filesystem template.
    pub fresh_template: bool,
    /// The guest network, which also decides the application's resolver.
    pub network: Network,
    /// Declared application TCP ports reachable through forwarding.
    pub tcp_ports: Vec<u16>,
}

impl BootConfig {
    /// Encode as one kernel argument.
    pub fn kernel_argument(&self) -> io::Result<String> {
        let json = serde_json::to_vec(self).map_err(io::Error::other)?;
        let mut argument = format!("{KERNEL_ARGUMENT}=");
        for byte in json {
            argument.push_str(&format!("{byte:02x}"));
        }
        Ok(argument)
    }

    /// Decode from a kernel command line.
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

    /// Decode a boot file's contents.
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > MAX_BYTES {
            return Err(io::Error::other("boot configuration is too large"));
        }
        let config: Self = serde_json::from_slice(bytes).map_err(io::Error::other)?;
        config.validate()?;
        Ok(config)
    }

    /// Check identities before the agent trusts them.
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

/// The socket a container agent listens on for host connections to `port`.
/// Names are short because Unix socket paths are limited to 108 bytes.
pub fn guest_socket(channel: &Path, port: u32) -> PathBuf {
    channel.join(format!("g{port}"))
}

/// The socket the host listens on for container connections to `port`.
pub fn host_socket(channel: &Path, port: u32) -> PathBuf {
    channel.join(format!("h{port}"))
}

#[cfg(test)]
mod tests;
