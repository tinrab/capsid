use std::collections::BTreeMap;

use capsid_core::{is_default, len_u64, named_enum, units::KIB};
use capsid_protocol::GuestResult;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{
    SECRET_NAME, Validate,
    error::{Error, Result},
};

pub const LOG_CAPACITY: usize = capsid_protocol::LOG_RETENTION_BYTES;

// What the logs of ended instances hold together in the cluster.
pub const MAX_KEPT_MIB: u64 = 512;

// What keeping a log takes besides its text.
pub const KEPT_OVERHEAD_BYTES: u64 = KIB;

const MAX_HEADERS: usize = 16;

const MAX_HEADER_NAME_BYTES: usize = 64;

const MAX_URL_BYTES: usize = 2048;

// Where workers send the logs of a project and of those below it, as OTLP over
// HTTP with JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Sink {
    pub url: String,

    // The names of the project's secrets that hold their values.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

impl Sink {
    pub fn parse(url: &str) -> Result<Url> {
        Url::parse(url)
            .ok()
            .filter(|parsed| {
                url.len() <= MAX_URL_BYTES
                    && matches!(parsed.scheme(), "http" | "https")
                    && parsed.host_str().is_some_and(|host| !host.is_empty())
                    && parsed.username().is_empty()
                    && parsed.password().is_none()
                    && parsed.fragment().is_none()
            })
            .ok_or_else(|| {
                Error::invalid(
                    "a log sink is a URL such as https://otel.example/v1/logs, without credentials",
                )
            })
    }
}

impl Validate for Sink {
    fn validate(&self) -> Result<()> {
        Self::parse(&self.url)?;
        let token = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-';
        let header = |name: &String| {
            !name.is_empty() && name.len() <= MAX_HEADER_NAME_BYTES && name.bytes().all(token)
        };
        if self.headers.len() > MAX_HEADERS
            || !self.headers.keys().all(header)
            || self.headers.contains_key("host")
            || self.headers.contains_key("content-length")
        {
            return Err(Error::invalid(format!(
                "a log sink has at most {MAX_HEADERS} headers, with names in lowercase such as x-api-key"
            )));
        }

        for secret in self.headers.values() {
            SECRET_NAME.validate(secret)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SetSinkRequest {
    // Without one, the logs go where a project above sends them, if it does.
    pub sink: Option<Sink>,
}

// The sink that applies to a project.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SinkStatus {
    // The project's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink: Option<Sink>,

    // A project above has one, which applies without an own.
    #[serde(default, skip_serializing_if = "is_default")]
    pub inherited: bool,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum LogStream {
        #[default]
        Application = "application",
        Serial = "serial",
    }
}

impl LogStream {
    pub fn selected(serial: bool) -> Self {
        if serial {
            Self::Serial
        } else {
            Self::Application
        }
    }

    pub fn file_name(self) -> &'static str {
        match self {
            Self::Application => "application-log.json",
            Self::Serial => "serial-log.json",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RetainedLog {
    pub start: u64,

    pub end: u64,

    #[serde(with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub bytes: Vec<u8>,
}

impl RetainedLog {
    pub fn append(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        if offset < self.end {
            return Err(Error::internal("log offsets moved backwards"));
        }

        if offset > self.end {
            self.bytes.clear();
            self.start = offset;
        }

        self.end = offset
            .checked_add(len_u64(bytes.len()))
            .ok_or_else(|| Error::internal("log offset overflow"))?;
        if bytes.len() >= LOG_CAPACITY {
            self.bytes.clear();
            self.bytes
                .extend_from_slice(&bytes[bytes.len() - LOG_CAPACITY..]);
        } else {
            let discard = (self.bytes.len() + bytes.len()).saturating_sub(LOG_CAPACITY);
            self.bytes.drain(..discard);
            self.bytes.extend_from_slice(bytes);
        }

        self.start = self.end - len_u64(self.bytes.len());
        Ok(())
    }

    pub fn chunk(&self, requested: u64) -> GuestResult {
        let length = self.bytes.len();
        // The window holds the bytes from `start` to `end`.
        let index = usize::try_from(requested.saturating_sub(self.start))
            .map_or(length, |index| index.min(length));
        let offset = self.start + len_u64(index);
        let count = (length - index).min(capsid_protocol::MAX_LOG_CHUNK);
        GuestResult::Logs {
            offset,
            next_offset: offset + len_u64(count),
            truncated: requested < self.start,
            bytes: self.bytes[index..index + count].to_vec(),
        }
    }
}

impl Validate for RetainedLog {
    fn validate(&self) -> Result<()> {
        if self.bytes.len() > LOG_CAPACITY
            || self.start.checked_add(len_u64(self.bytes.len())) != Some(self.end)
        {
            return Err(Error::invalid("invalid retained log window"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_sink_is_a_plain_url_with_headers_from_secrets() {
        let sink = |url: &str, header: &str| Sink {
            url: url.into(),
            headers: [(header.to_owned(), "otel-key".to_owned())].into(),
        };
        let url = "https://otel.example/v1/logs";
        assert!(sink(url, "authorization").validate().is_ok());
        assert!(
            sink("http://10.0.0.5:4318/v1/logs", "x-api-key")
                .validate()
                .is_ok()
        );
        for (url, header) in [
            ("https://key:word@otel.example/", "x-api-key"),
            ("file:///etc/passwd", "x-api-key"),
            ("otel.example", "x-api-key"),
            (url, "X-Api-Key"),
            (url, "host"),
            (url, "a\r\nb"),
        ] {
            assert!(sink(url, header).validate().is_err(), "{url} {header}");
        }
    }

    #[test]
    fn test_retained_log_bounds_memory_and_reports_lost_history() -> Result {
        let mut log = RetainedLog::default();
        log.append(0, &vec![1; LOG_CAPACITY + 7])?;
        assert_eq!(
            (log.start, log.end, log.bytes.len()),
            (7, len_u64(LOG_CAPACITY) + 7, LOG_CAPACITY)
        );
        assert!(matches!(
            log.chunk(0),
            GuestResult::Logs {
                offset: 7,
                truncated: true,
                ..
            }
        ));
        log.append(log.end + 100, b"gap")?;
        assert_eq!(log.bytes, b"gap");
        assert!(log.append(0, b"stale").is_err());
        Ok(())
    }
}
