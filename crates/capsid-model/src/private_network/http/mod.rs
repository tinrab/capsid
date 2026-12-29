use std::{collections::BTreeMap, fmt};

use capsid_core::{
    is_default,
    units::{KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{
    Name, Validate,
    error::{Error, Result},
    private_network::{Caller, Replica, ServicePort},
};

// The longest path a caller may send.
const MAX_REQUEST_PATH_BYTES: usize = bytes_usize(8 * KIB);

const MAX_METHODS: usize = 8;

const MAX_HEADERS: usize = 8;

const MAX_PATH_BYTES: usize = 256;

const MAX_HEADER_VALUE_BYTES: usize = 256;

// The header that names the caller of each request a rule admits.
pub const CALLER_HEADER: &str = "capsid-caller";

// A request a provided port admits: a path, exact or a prefix ending in `/*`,
// with the methods, callers, and headers it needs. A port with rules serves
// HTTP/1.1 only, and a request no rule admits is refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HttpRule {
    pub service: ServicePort,

    pub path: String,

    // Any method when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub methods: Vec<String>,

    // Narrows the attachment's callers for this rule; any caller it admits
    // when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub callers: Vec<Caller>,

    // Headers a request must carry, with `*` for any value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,

    // Admits an `Upgrade` request, after which the connection is spliced.
    #[serde(default, skip_serializing_if = "is_default")]
    pub upgrade: bool,
}

// Who sent a private connection, as rules and the `capsid-caller` header
// name it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Identity {
    // The path of the caller's project from the backend's down, if it is
    // another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    pub instance: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<Name>,
}

impl Identity {
    pub fn is(&self, caller: &Caller) -> bool {
        self.project == caller.project
            && match &caller.replica {
                Replica::Workload(name) => self.workload.as_ref() == Some(name),
                Replica::Instance(name) => *name == self.instance,
            }
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(project) = &self.project {
            write!(formatter, "{project}/")?;
        }

        match &self.workload {
            Some(workload) => write!(formatter, "workload/{workload}"),
            None => write!(formatter, "instance/{}", self.instance),
        }
    }
}

// What a rule check sees of a request: its method, its path after
// `normalize_path`, and a way to read a header.
pub struct HttpRequest<'a> {
    pub method: &'a str,

    pub path: &'a str,

    pub header: &'a dyn Fn(&str) -> Option<&'a str>,

    pub upgrade: bool,
}

impl HttpRule {
    // Parses the command-line form `SERVICE:PORT [METHOD,…] PATH [CALLER,…]`,
    // where the path is the word that starts with `/`.
    pub fn parse_flag(value: &str) -> Result<Self> {
        let usage = || Error::invalid("an HTTP rule is 'SERVICE:PORT [METHOD,…] PATH [CALLER,…]'");
        let words: Vec<&str> = value.split_whitespace().collect();
        let (service, rest) = words.split_first().ok_or_else(usage)?;
        let at = rest
            .iter()
            .position(|word| word.starts_with('/'))
            .ok_or_else(usage)?;
        let (methods, path, callers) = match (&rest[..at], &rest[at + 1..]) {
            ([], []) => ("", rest[at], ""),
            ([methods], []) => (*methods, rest[at], ""),
            ([], [callers]) => ("", rest[at], *callers),
            ([methods], [callers]) => (*methods, rest[at], *callers),
            _ => return Err(usage()),
        };
        let list = |words: &str| -> Vec<String> {
            words
                .split(',')
                .filter(|word| !word.is_empty())
                .map(str::to_owned)
                .collect()
        };
        let rule = Self {
            service: service.parse()?,
            path: path.to_owned(),
            methods: list(methods),
            callers: list(callers)
                .iter()
                .map(|caller| caller.parse())
                .collect::<Result<_>>()?,
            headers: BTreeMap::new(),
            upgrade: false,
        };
        rule.validate()?;
        Ok(rule)
    }

    fn admits_path(&self, path: &str) -> bool {
        match self.path.strip_suffix('*') {
            Some(prefix) => path.starts_with(prefix) || path == &prefix[..prefix.len() - 1],
            None => path == self.path,
        }
    }

    // Whether this rule admits `request` from `caller`.
    pub fn admits(&self, request: &HttpRequest<'_>, caller: &Identity) -> bool {
        self.admits_path(request.path)
            && (self.methods.is_empty() || self.methods.iter().any(|m| m == request.method))
            && (self.callers.is_empty() || self.callers.iter().any(|c| caller.is(c)))
            && (!request.upgrade || self.upgrade)
            && self.headers.iter().all(|(name, wanted)| {
                (request.header)(name).is_some_and(|value| wanted == "*" || value == wanted)
            })
    }
}

impl Validate for HttpRule {
    fn validate(&self) -> Result<()> {
        // A prefix keeps its slash: `/v1/*` matches below `/v1/`.
        let pattern = self.path.strip_suffix('*').unwrap_or(&self.path);
        if self.path.len() > MAX_PATH_BYTES
            || pattern.contains('*')
            || (self.path.ends_with('*') && !pattern.ends_with('/'))
            || normalize_path(pattern).ok().as_deref() != Some(pattern)
        {
            return Err(Error::invalid(
                "an HTTP rule path is a normalized absolute path, optionally ending in /*",
            ));
        }

        if self.methods.len() > MAX_METHODS
            || self.methods.iter().any(|method| {
                method.is_empty()
                    || method.len() > 16
                    || !method.bytes().all(|b| b.is_ascii_uppercase())
                    || method == "CONNECT"
            })
        {
            return Err(Error::invalid(format!(
                "HTTP rule methods are at most {MAX_METHODS} uppercase names other than CONNECT"
            )));
        }

        if self.headers.len() > MAX_HEADERS
            || self.headers.iter().any(|(name, value)| {
                name.is_empty()
                    || !name
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                    || name == CALLER_HEADER
                    || value.is_empty()
                    || value.len() > MAX_HEADER_VALUE_BYTES
                    || !value.bytes().all(|b| (0x20..0x7f).contains(&b))
            })
        {
            return Err(Error::invalid(format!(
                "HTTP rule headers are at most {MAX_HEADERS} lowercase names, other than {CALLER_HEADER}, with printable values"
            )));
        }
        Ok(())
    }
}

fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

fn hex(byte: u8) -> Option<u8> {
    let digit = char::from(byte).to_digit(16)?;
    u8::try_from(digit).ok()
}

// A request path as rules match it and the backend receives it: encoded
// unreserved characters are decoded, and a path that could mean something
// else to the backend is refused rather than rewritten.
pub fn normalize_path(path: &str) -> Result<String> {
    let refused = || Error::invalid("refused request path");
    let bytes = path.as_bytes();
    if bytes.first() != Some(&b'/') || bytes.len() > MAX_REQUEST_PATH_BYTES {
        return Err(refused());
    }

    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(0x21..0x7f).contains(&byte) || byte == b'\\' {
            return Err(refused());
        }

        if byte != b'%' {
            decoded.push(byte);
            index += 1;
            continue;
        }

        let (Some(high), Some(low)) = (
            bytes.get(index + 1).copied().and_then(hex),
            bytes.get(index + 2).copied().and_then(hex),
        ) else {
            return Err(refused());
        };
        let value = high << 4 | low;
        if matches!(value, b'/' | b'\\' | 0) {
            return Err(refused());
        }

        if unreserved(value) {
            decoded.push(value);
        } else {
            decoded.push(b'%');
            decoded.push(bytes[index + 1].to_ascii_uppercase());
            decoded.push(bytes[index + 2].to_ascii_uppercase());
        }

        index += 3;
    }

    let decoded = String::from_utf8(decoded).map_err(|error| refused().with_source(error))?;
    let segments: Vec<&str> = decoded[1..].split('/').collect();
    let last = segments.len() - 1;
    for (position, segment) in segments.iter().enumerate() {
        // Only the last segment may be empty: the root, or a trailing slash.
        if (segment.is_empty() && position != last) || matches!(*segment, "." | "..") {
            return Err(refused());
        }
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests;
