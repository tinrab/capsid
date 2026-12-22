use std::{collections::BTreeMap, fmt, num::NonZeroU16, result, str::FromStr};

use capsid_core::{
    is_default, range,
    units::{KIB, MINUTE_MS, SECOND_MS, bytes_usize},
};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{
    Error, Result,
    lifecycle::{self, DEFAULT_STOP_GRACE_MS, InitStep, Sidecar},
    path::{self, is_absolute},
};

pub const MAX_ARGS: usize = 128;

pub const MAX_ARG_BYTES: usize = bytes_usize(4 * KIB);

pub const MAX_ENVIRONMENT: usize = 128;

pub const MAX_ENVIRONMENT_NAME_BYTES: usize = 128;

pub const MAX_ENVIRONMENT_VALUE_BYTES: usize = bytes_usize(4 * KIB);

pub const MAX_USER_BYTES: usize = 256;

const MAX_HTTP_PATH_BYTES: usize = 2048;

pub fn validate_process_input(
    argv: &[String],
    environment: &BTreeMap<String, String>,
) -> Result<()> {
    if argv.len() > MAX_ARGS {
        return Err(Error::invalid(format!(
            "a command has at most {MAX_ARGS} arguments"
        )));
    }

    for (index, argument) in argv.iter().enumerate() {
        if argument.len() > MAX_ARG_BYTES || argument.contains('\0') {
            return Err(Error::invalid(format!(
                "argument {index} is longer than {MAX_ARG_BYTES} bytes or holds a NUL"
            )));
        }
    }

    if environment.len() > MAX_ENVIRONMENT {
        return Err(Error::invalid(format!(
            "an environment has at most {MAX_ENVIRONMENT} variables"
        )));
    }

    for (name, value) in environment {
        if !is_environment_name(name) {
            return Err(Error::invalid(format!(
                "environment variable {name:?} is not a name of 1 to {MAX_ENVIRONMENT_NAME_BYTES} bytes without `=` or NUL"
            )));
        }

        if value.len() > MAX_ENVIRONMENT_VALUE_BYTES || value.contains('\0') {
            return Err(Error::invalid(format!(
                "environment variable {name} is longer than {MAX_ENVIRONMENT_VALUE_BYTES} bytes or holds a NUL"
            )));
        }
    }
    Ok(())
}

pub fn is_environment_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_ENVIRONMENT_NAME_BYTES && !name.contains(['=', '\0'])
}

// The Linux signals 1 to 31, by number; `SIGRTMIN` and above are not
// accepted.
const SIGNALS: [&str; 31] = [
    "HUP", "INT", "QUIT", "ILL", "TRAP", "ABRT", "BUS", "FPE", "KILL", "USR1", "SEGV", "USR2",
    "PIPE", "ALRM", "TERM", "STKFLT", "CHLD", "CONT", "STOP", "TSTP", "TTIN", "TTOU", "URG",
    "XCPU", "XFSZ", "VTALRM", "PROF", "WINCH", "IO", "PWR", "SYS",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "u8", into = "u8")]
pub struct Signal(u8);

impl Signal {
    pub fn number(self) -> i32 {
        i32::from(self.0)
    }
}

impl Default for Signal {
    fn default() -> Self {
        Self(15)
    }
}

impl TryFrom<u8> for Signal {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        if (1..=SIGNALS.len()).contains(&usize::from(value)) {
            Ok(Self(value))
        } else {
            Err(Error::invalid(format!(
                "signal {value} is not a Linux signal from 1 to {}",
                SIGNALS.len()
            )))
        }
    }
}

impl From<Signal> for u8 {
    fn from(value: Signal) -> Self {
        value.0
    }
}

impl fmt::Display for Signal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "SIG{}", SIGNALS[usize::from(self.0) - 1])
    }
}

impl FromStr for Signal {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let name = value.strip_prefix("SIG").unwrap_or(value);
        let alias = match name {
            "IOT" => "ABRT",
            "CLD" => "CHLD",
            "POLL" => "IO",
            name => name,
        };
        let number = match (1..).zip(SIGNALS).find(|(_, known)| *known == alias) {
            Some((number, _)) => number,
            None => value.parse::<u8>().map_err(|error| {
                Error::invalid(format!("unsupported signal {value}")).with_source(error)
            })?,
        };
        Self::try_from(number)
    }
}

// A check the guest agent runs against the application: readiness gates
// traffic and updates, and liveness restarts an application that stops
// answering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Probe {
    File { path: String },

    Http(HttpProbe),

    Tcp(TcpProbe),

    Command(CommandProbe),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HttpProbe {
    pub port: NonZeroU16,

    pub path: String,

    #[serde(flatten, deserialize_with = "Timing::network")]
    pub timing: Timing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TcpProbe {
    pub port: NonZeroU16,

    #[serde(flatten, deserialize_with = "Timing::network")]
    pub timing: Timing,
}

// Runs `argv` in the application's root, as its user and with its
// environment; exit status 0 is a success.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CommandProbe {
    pub argv: Vec<String>,

    #[serde(flatten, deserialize_with = "Timing::command")]
    pub timing: Timing,
}

// How often a probe checks and how many results change its verdict. Its
// fields sit beside the probe's own, and each kind of probe fills the ones
// left out with its own defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Timing {
    pub interval_ms: u64,

    pub timeout_ms: u64,

    pub success_threshold: u16,

    pub failure_threshold: u16,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct TimingFields {
    interval_ms: Option<u64>,

    timeout_ms: Option<u64>,

    success_threshold: Option<u16>,

    failure_threshold: Option<u16>,
}

const NETWORK_INTERVAL_MS: u64 = SECOND_MS;

const NETWORK_TIMEOUT_MS: u64 = 500;

const COMMAND_INTERVAL_MS: u64 = 5 * SECOND_MS;

const COMMAND_TIMEOUT_MS: u64 = 2 * SECOND_MS;

const MIN_INTERVAL_MS: u64 = 100;

const MAX_INTERVAL_MS: u64 = MINUTE_MS;

const MIN_TIMEOUT_MS: u64 = 50;

const MAX_TIMEOUT_MS: u64 = 30 * SECOND_MS;

const MAX_THRESHOLD: u16 = 10;

const SUCCESS_THRESHOLD: u16 = 1;

const FAILURE_THRESHOLD: u16 = 3;

impl Timing {
    pub const NETWORK: Self = Self::with_defaults(NETWORK_INTERVAL_MS, NETWORK_TIMEOUT_MS);

    pub const COMMAND: Self = Self::with_defaults(COMMAND_INTERVAL_MS, COMMAND_TIMEOUT_MS);

    const fn with_defaults(interval_ms: u64, timeout_ms: u64) -> Self {
        Self {
            interval_ms,
            timeout_ms,
            success_threshold: SUCCESS_THRESHOLD,
            failure_threshold: FAILURE_THRESHOLD,
        }
    }

    fn fill<'de, D: Deserializer<'de>>(
        deserializer: D,
        defaults: Self,
    ) -> result::Result<Self, D::Error> {
        let fields = TimingFields::deserialize(deserializer)?;
        Ok(Self {
            interval_ms: fields.interval_ms.unwrap_or(defaults.interval_ms),
            timeout_ms: fields.timeout_ms.unwrap_or(defaults.timeout_ms),
            success_threshold: fields
                .success_threshold
                .unwrap_or(defaults.success_threshold),
            failure_threshold: fields
                .failure_threshold
                .unwrap_or(defaults.failure_threshold),
        })
    }

    fn network<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
        Self::fill(deserializer, Self::NETWORK)
    }

    fn command<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
        Self::fill(deserializer, Self::COMMAND)
    }

    fn validate(self) -> Result<()> {
        range::check(
            "interval_ms",
            self.interval_ms,
            MIN_INTERVAL_MS..=MAX_INTERVAL_MS,
        )?;
        range::check(
            "timeout_ms",
            self.timeout_ms,
            MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS,
        )?;
        range::check(
            "success_threshold",
            self.success_threshold,
            1..=MAX_THRESHOLD,
        )?;
        range::check(
            "failure_threshold",
            self.failure_threshold,
            1..=MAX_THRESHOLD,
        )?;
        if self.timeout_ms > self.interval_ms {
            return Err(Error::invalid(
                "a check's timeout_ms must not exceed its interval_ms",
            ));
        }
        Ok(())
    }
}

impl Probe {
    pub fn http(input: &str) -> Result<Self> {
        let (port, path) = input
            .split_once(':')
            .ok_or_else(|| Error::invalid("HTTP readiness expects PORT:/path"))?;
        let probe = Self::Http(HttpProbe {
            port: port.parse().map_err(|error| {
                Error::invalid("HTTP readiness port must be 1..65535").with_source(error)
            })?,
            path: path.into(),
            timing: Timing::NETWORK,
        });
        probe.validate()?;
        Ok(probe)
    }

    pub fn timing(&self) -> Option<Timing> {
        match self {
            Self::File { .. } => None,
            Self::Http(HttpProbe { timing, .. })
            | Self::Tcp(TcpProbe { timing, .. })
            | Self::Command(CommandProbe { timing, .. }) => Some(*timing),
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::File { path } => return validate_path(path),
            Self::Http(probe) => validate_http_path(&probe.path)?,
            Self::Tcp(_) => {}
            Self::Command(probe) => {
                if probe.argv.first().is_none_or(String::is_empty) {
                    return Err(Error::invalid("command checks require an executable"));
                }

                validate_process_input(&probe.argv, &BTreeMap::new())?;
            }
        }
        self.timing().map_or(Ok(()), Timing::validate)
    }

    // A liveness check needs something to ask the running application.
    pub fn validate_liveness(&self) -> Result<()> {
        if matches!(self, Self::File { .. }) {
            return Err(Error::invalid(
                "liveness checks are http, tcp, or command checks; a file only says the application started",
            ));
        }
        self.validate()
    }
}

fn validate_http_path(path: &str) -> Result<()> {
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.len() > MAX_HTTP_PATH_BYTES
        || path
            .bytes()
            .any(|byte| !byte.is_ascii_graphic() || byte == b'#')
    {
        return Err(Error::invalid(format!(
            "HTTP readiness and liveness checks require an ASCII origin-form path of at most {MAX_HTTP_PATH_BYTES} bytes, without spaces, fragments, or control characters"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ProcessSettings {
    pub working_directory: String,

    pub user: String,

    pub stop_signal: Signal,

    pub readiness: Option<Probe>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness: Option<Probe>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub init: Vec<InitStep>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sidecars: Vec<Sidecar>,

    // Runs before the stop signal, inside the stop grace.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pre_stop: Vec<String>,

    // From the start of a stop to the kill of every process that is left.
    #[serde(default = "default_stop_grace_ms")]
    pub stop_grace_ms: u64,

    // The application stops itself with SIGSTOP once it is set up. The host may
    // save the guest then, and lets it go on.
    #[serde(default, skip_serializing_if = "is_default")]
    pub snapshot: bool,
}

fn default_stop_grace_ms() -> u64 {
    DEFAULT_STOP_GRACE_MS
}

impl Default for ProcessSettings {
    fn default() -> Self {
        Self {
            working_directory: "/".to_owned(),
            user: "0".to_owned(),
            stop_signal: Signal::default(),
            readiness: None,
            liveness: None,
            init: Vec::new(),
            sidecars: Vec::new(),
            pre_stop: Vec::new(),
            stop_grace_ms: DEFAULT_STOP_GRACE_MS,
            snapshot: false,
        }
    }
}

impl ProcessSettings {
    pub fn validate(&self) -> Result<()> {
        validate_path(&self.working_directory)?;
        validate_user(&self.user)?;
        if let Some(probe) = &self.readiness {
            probe.validate()?;
        }

        if let Some(probe) = &self.liveness {
            probe.validate_liveness()?;
        }

        lifecycle::validate(
            &self.init,
            &self.sidecars,
            &self.pre_stop,
            self.stop_grace_ms,
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ExecOverrides {
    pub user: Option<String>,

    pub working_directory: Option<String>,

    pub environment: BTreeMap<String, String>,
}

impl ExecOverrides {
    pub fn validate(&self) -> Result<()> {
        if let Some(user) = &self.user {
            validate_user(user)?;
        }

        if let Some(path) = &self.working_directory {
            validate_path(path)?;
        }
        Ok(())
    }
}

fn validate_path(path: &str) -> Result<()> {
    if !is_absolute(path.as_bytes()) {
        return Err(Error::invalid(format!(
            "process paths must be absolute guest paths of at most {} bytes",
            path::MAX_BYTES
        )));
    }
    Ok(())
}

fn validate_user(user: &str) -> Result<()> {
    let parts = user.split(':').collect::<Vec<_>>();
    if user.len() > MAX_USER_BYTES
        || parts.len() > 2
        || parts.iter().any(|part| {
            part.is_empty()
                || part.contains(['\0', '/', '\n', '\r'])
                || part.bytes().any(|byte| byte.is_ascii_whitespace())
                || (part.bytes().all(|byte| byte.is_ascii_digit())
                    && part.parse::<u32>().map_or(true, |id| id == u32::MAX))
        })
    {
        return Err(Error::invalid(
            "user must be USER[:GROUP] with valid names or numeric IDs below 4294967295",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_process_input_names_the_argument_or_variable_that_is_wrong() {
        let refusal = |argv: &[&str], environment: &[(&str, &str)]| {
            let argv = argv
                .iter()
                .map(|value| (*value).to_owned())
                .collect::<Vec<_>>();
            let environment = environment
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect();
            validate_process_input(&argv, &environment)
                .err()
                .map_or_default(|error| error.to_string())
        };
        assert_eq!(refusal(&["sh", "-c"], &[("A", "b")]), "");
        assert!(refusal(&["sh", "a\0b"], &[]).contains("argument 1"));
        assert!(refusal(&[], &[("A=B", "")]).contains("\"A=B\""));
        assert!(refusal(&[], &[("TOKEN", "a\0b")]).contains("variable TOKEN"));
    }

    #[test]
    fn test_checks_accept_only_bounded_loopback_http_paths_commands_and_timing() -> Result {
        assert!(Probe::http("8080:/health?check=ready").is_ok());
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
            assert!(Probe::http(input).is_err(), "{input:?}");
        }
        for input in [
            serde_json::json!({"kind":"http", "port":80,"path":"/", "interval_ms":99}),
            serde_json::json!({"kind":"http", "port":80,"path":"/", "timeout_ms":1001}),
            serde_json::json!({"kind":"tcp", "port":80, "success_threshold":11}),
            serde_json::json!({"kind":"command", "argv":[]}),
            serde_json::json!({"kind":"http", "port":80,"path":"/", "failure_threshold":0}),
        ] {
            assert!(serde_json::from_value::<Probe>(input)?.validate().is_err());
        }
        assert!(
            serde_json::from_value::<Probe>(
                serde_json::json!({"kind":"http", "port":80,"path":"/","host":"169.254.169.254"})
            )
            .is_err()
        );
        let tcp: Probe = serde_json::from_value(serde_json::json!({"kind":"tcp", "port":5432}))?;
        assert!(tcp.validate_liveness().is_ok());
        let file = Probe::File {
            path: "/ready".into(),
        };
        assert!(file.validate().is_ok() && file.validate_liveness().is_err());
        Ok(())
    }

    #[test]
    fn test_validates_signals_at_text_and_wire_boundaries() -> Result {
        assert_eq!("SIGUSR1".parse::<Signal>()?.number(), 10);
        assert_eq!("TERM".parse::<Signal>()?, "15".parse()?);
        for value in ["0", "32", "64", "-1", "SIGBOGUS"] {
            assert!(value.parse::<Signal>().is_err());
        }
        assert!(serde_json::from_str::<Signal>("255").is_err());
        Ok(())
    }

    #[test]
    fn test_rejects_invalid_user_ids_and_relative_working_directories() {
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
