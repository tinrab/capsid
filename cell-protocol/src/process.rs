use std::{collections::BTreeMap, io, num::NonZeroU16, str::FromStr};

use serde::{Deserialize, Serialize};

/// Supported Linux non-realtime stop signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub struct StopSignal(u8);

impl StopSignal {
    /// Linux signal number, validated at construction.
    pub fn number(self) -> i32 {
        i32::from(self.0)
    }
}

impl Default for StopSignal {
    fn default() -> Self {
        Self(15)
    }
}

impl TryFrom<u8> for StopSignal {
    type Error = io::Error;

    fn try_from(value: u8) -> io::Result<Self> {
        if (1..=31).contains(&value) {
            Ok(Self(value))
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsupported stop signal; use a Linux signal from 1 to 31",
            ))
        }
    }
}

impl From<StopSignal> for u8 {
    fn from(value: StopSignal) -> Self {
        value.0
    }
}

impl FromStr for StopSignal {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let name = value.strip_prefix("SIG").unwrap_or(value);
        let signal = match name {
            "HUP" => 1,
            "INT" => 2,
            "QUIT" => 3,
            "ILL" => 4,
            "TRAP" => 5,
            "ABRT" | "IOT" => 6,
            "BUS" => 7,
            "FPE" => 8,
            "KILL" => 9,
            "USR1" => 10,
            "SEGV" => 11,
            "USR2" => 12,
            "PIPE" => 13,
            "ALRM" => 14,
            "TERM" => 15,
            "STKFLT" => 16,
            "CHLD" | "CLD" => 17,
            "CONT" => 18,
            "STOP" => 19,
            "TSTP" => 20,
            "TTIN" => 21,
            "TTOU" => 22,
            "URG" => 23,
            "XCPU" => 24,
            "XFSZ" => 25,
            "VTALRM" => 26,
            "PROF" => 27,
            "WINCH" => 28,
            "IO" | "POLL" => 29,
            "PWR" => 30,
            "SYS" => 31,
            _ => value.parse::<u8>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "unsupported stop signal name or number",
                )
            })?,
        };
        Self::try_from(signal)
    }
}

/// An explicitly configured application readiness probe. Absence means that no
/// application readiness has been established, even after successful launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadinessProbe {
    /// A regular file inside the application's filesystem.
    File {
        /// Absolute guest path.
        path: String,
    },
    /// HTTP GET on guest IPv4 loopback. Only 200..299 succeeds; redirects fail.
    Http {
        /// Guest loopback TCP port.
        port: NonZeroU16,
        /// Origin-form path and optional query. No host or scheme is accepted.
        path: String,
        /// Minimum time between check starts, in milliseconds.
        #[serde(default = "default_interval")]
        interval_ms: u64,
        /// Deadline for connect, request, and complete response headers.
        #[serde(default = "default_timeout")]
        timeout_ms: u64,
        /// Successes needed before admitting new connections.
        #[serde(default = "default_success")]
        success_threshold: u16,
        /// Failures needed to withdraw new connections after readiness.
        #[serde(default = "default_failure")]
        failure_threshold: u16,
    },
}

fn default_interval() -> u64 {
    1_000
}
fn default_timeout() -> u64 {
    500
}
fn default_success() -> u16 {
    1
}
fn default_failure() -> u16 {
    3
}

impl ReadinessProbe {
    /// Parse the compact CLI HTTP probe, with the documented default timing.
    pub fn http(input: &str) -> io::Result<Self> {
        let (port, path) = input
            .split_once(':')
            .ok_or_else(|| io::Error::other("HTTP readiness expects PORT:/path"))?;
        let probe = Self::Http {
            port: port
                .parse()
                .map_err(|_| io::Error::other("HTTP readiness port must be 1..65535"))?,
            path: path.into(),
            interval_ms: default_interval(),
            timeout_ms: default_timeout(),
            success_threshold: default_success(),
            failure_threshold: default_failure(),
        };
        probe.validate()?;
        Ok(probe)
    }

    /// Validate bounded check input before acquisition, persistence, or guest launch.
    pub fn validate(&self) -> io::Result<()> {
        match self {
            Self::File { path } => validate_path(path),
            Self::Http {
                path,
                interval_ms,
                timeout_ms,
                success_threshold,
                failure_threshold,
                ..
            } => {
                if !path.starts_with('/')
                    || path.starts_with("//")
                    || path.len() > 2048
                    || path
                        .bytes()
                        .any(|byte| !byte.is_ascii_graphic() || byte == b'#')
                {
                    return Err(io::Error::other(
                        "HTTP readiness requires an ASCII origin-form path of at most 2048 bytes, without spaces, fragments, or control characters",
                    ));
                }
                if !(100..=60_000).contains(interval_ms)
                    || !(50..=5_000).contains(timeout_ms)
                    || timeout_ms > interval_ms
                    || !(1..=10).contains(success_threshold)
                    || !(1..=10).contains(failure_threshold)
                {
                    return Err(io::Error::other(
                        "readiness requires interval 100..60000 ms, timeout 50..5000 ms no greater than interval, and thresholds 1..10",
                    ));
                }
                Ok(())
            }
        }
    }
}

/// Resolved process settings persisted with an instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessSettings {
    /// Absolute directory inside the application filesystem.
    pub working_directory: String,
    /// Image-local user or UID, optionally followed by a group or GID.
    pub user: String,
    /// Signal sent before the grace deadline and forced termination.
    pub stop_signal: StopSignal,
    /// Optional application readiness check, separate from agent readiness.
    pub readiness: Option<ReadinessProbe>,
}

impl Default for ProcessSettings {
    fn default() -> Self {
        Self {
            working_directory: "/".to_owned(),
            user: "0".to_owned(),
            stop_signal: StopSignal::default(),
            readiness: None,
        }
    }
}

impl ProcessSettings {
    /// Validate untrusted process metadata before launch or durable creation.
    pub fn validate(&self) -> io::Result<()> {
        validate_path(&self.working_directory)?;
        validate_user(&self.user)?;
        if let Some(probe) = &self.readiness {
            probe.validate()?;
        }
        Ok(())
    }
}

/// Explicit changes to an exec process. Omitted settings inherit the already
/// resolved identity and launch context rather than looking up the main user again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExecOverrides {
    /// Optional image-local identity override.
    pub user: Option<String>,
    /// Optional absolute guest directory override.
    pub working_directory: Option<String>,
    /// Explicit environment values merged over the instance environment.
    pub environment: BTreeMap<String, String>,
}

impl ExecOverrides {
    /// Validate optional identity and path syntax. Command validation also bounds
    /// the merged environment before process creation.
    pub fn validate(&self) -> io::Result<()> {
        if let Some(user) = &self.user {
            validate_user(user)?;
        }
        if let Some(path) = &self.working_directory {
            validate_path(path)?;
        }
        Ok(())
    }
}

fn validate_path(path: &str) -> io::Result<()> {
    if !path.starts_with('/') || path.len() > 4096 || path.contains('\0') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "process paths must be absolute guest paths of at most 4096 bytes",
        ));
    }
    Ok(())
}

fn validate_user(user: &str) -> io::Result<()> {
    let parts = user.split(':').collect::<Vec<_>>();
    if user.len() > 256
        || parts.len() > 2
        || parts.iter().any(|part| {
            part.is_empty()
                || part.contains(['\0', '/', '\n', '\r'])
                || part.bytes().any(|byte| byte.is_ascii_whitespace())
                || (part.bytes().all(|byte| byte.is_ascii_digit())
                    && part.parse::<u32>().map_or(true, |id| id == u32::MAX))
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "user must be USER[:GROUP] with valid names or numeric IDs below 4294967295",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_accepts_only_bounded_loopback_http_paths_and_timing() -> io::Result<()> {
        assert!(ReadinessProbe::http("8080:/health?check=ready").is_ok());
        for input in [
            "0:/health",
            "65536:/",
            "example.com:/",
            "80:http://other/",
            "80://other/",
            "80:/a\r\nInjected:x",
            "80:/a b",
            "80:/#fragment",
        ] {
            assert!(ReadinessProbe::http(input).is_err(), "{input:?}");
        }
        for input in [
            serde_json::json!({"kind":"http", "port":80,"path":"/", "interval_ms":99}),
            serde_json::json!({"kind":"http", "port":80,"path":"/", "timeout_ms":1001}),
            serde_json::json!({"kind":"http", "port":80,"path":"/", "failure_threshold":0}),
        ] {
            assert!(
                serde_json::from_value::<ReadinessProbe>(input)?
                    .validate()
                    .is_err()
            );
        }
        assert!(
            serde_json::from_value::<ReadinessProbe>(
                serde_json::json!({"kind":"http", "port":80,"path":"/","host":"169.254.169.254"})
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn validates_stop_signals_at_text_and_wire_boundaries() -> io::Result<()> {
        assert_eq!("SIGUSR1".parse::<StopSignal>()?.number(), 10);
        assert_eq!("TERM".parse::<StopSignal>()?, "15".parse()?);
        for value in ["0", "32", "64", "-1", "SIGBOGUS"] {
            assert!(value.parse::<StopSignal>().is_err());
        }
        assert!(serde_json::from_str::<StopSignal>("255").is_err());
        Ok(())
    }

    #[test]
    fn rejects_invalid_user_ids_and_relative_working_directories() {
        for user in [
            "",
            ":0",
            "a:",
            "a:b:c",
            "4294967295",
            "a:4294967295",
            "a\nb",
        ] {
            assert!(
                ProcessSettings {
                    user: user.to_owned(),
                    ..Default::default()
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            ProcessSettings {
                working_directory: "relative".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
}
