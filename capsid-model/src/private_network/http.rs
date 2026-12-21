use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};

use crate::{
    Name, Validate,
    error::{Error, Result},
    private_network::{Caller, ServicePort},
};

pub const MAX_HTTP_RULES: usize = 32;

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
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub upgrade: bool,
}

// Who sent a private connection, as rules and the `capsid-caller` header
// name it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub instance: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<String>,
}

impl Identity {
    pub fn is(&self, caller: &Caller) -> bool {
        match caller {
            Caller::Workload(name) => self.workload.as_deref() == Some(name.as_str()),
            Caller::Instance(name) => *name == self.instance,
        }
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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
            return Err(Error::invalid(
                "HTTP rule methods are at most 8 uppercase names other than CONNECT",
            ));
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
            return Err(Error::invalid(
                "HTTP rule headers are at most 8 lowercase names, other than capsid-caller, with printable values",
            ));
        }
        Ok(())
    }
}

fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

// A request path as rules match it and the backend receives it: encoded
// unreserved characters are decoded, and a path that could mean something
// else to the backend is refused rather than rewritten.
pub fn normalize_path(path: &str) -> Result<String> {
    let refused = || Error::invalid("refused request path");
    let bytes = path.as_bytes();
    if bytes.first() != Some(&b'/') || bytes.len() > 8192 {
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

    let decoded = String::from_utf8(decoded).map_err(|_| refused())?;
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
mod tests {
    use capsid_core::testing;

    use super::*;

    #[test]
    fn test_paths_decode_unreserved_characters_and_refuse_ambiguous_forms() {
        for (path, normalized) in [
            ("/", "/"),
            ("/v1/orders", "/v1/orders"),
            ("/v1/", "/v1/"),
            ("/v1/%7Euser", "/v1/~user"),
            ("/v1/%41%62c", "/v1/Abc"),
            ("/v1/a%20b", "/v1/a%20b"),
            ("/v1/a%3fb", "/v1/a%3Fb"),
            ("/v1/.well-known", "/v1/.well-known"),
        ] {
            assert_eq!(
                normalize_path(path).ok().as_deref(),
                Some(normalized),
                "{path}"
            );
        }

        for path in [
            "",
            "v1",
            "/v1//x",
            "//admin",
            "/v1/./admin",
            "/v1/../admin",
            "/v1/%2e%2e/admin",
            "/v1/%2E/admin",
            "/v1/.%2e/admin",
            "/v1/%2fadmin",
            "/v1/%2Fadmin",
            "/v1/%5cadmin",
            "/v1\\admin",
            "/v1/%00",
            "/v1/%",
            "/v1/%4",
            "/v1/%zz",
            "/v1/\u{e9}",
            "/v1/a b",
            "/v1/\t",
            // Consul's CVE-2024-10005 bypassed path rules with these.
            "/v1/%2e%2e%2fadmin",
            "/v1/..%2fadmin",
            "/admin/..",
        ] {
            assert!(normalize_path(path).is_err(), "{path}");
        }
    }

    fn rule(path: &str) -> testing::Result<HttpRule> {
        Ok(HttpRule {
            service: "api:8080".parse()?,
            path: path.into(),
            methods: Vec::new(),
            callers: Vec::new(),
            headers: BTreeMap::new(),
            upgrade: false,
        })
    }

    fn admits(rule: &HttpRule, method: &str, path: &str, caller: &Identity) -> bool {
        let headers = |name: &str| (name == "x-tenant").then_some("blue");
        rule.admits(
            &HttpRequest {
                method,
                path,
                header: &headers,
                upgrade: false,
            },
            caller,
        )
    }

    #[test]
    fn test_rules_match_paths_methods_callers_and_headers() -> testing::Result {
        let web = Identity {
            instance: "web-0".parse()?,
            workload: Some("web".into()),
        };
        let job = Identity {
            instance: "job".parse()?,
            workload: None,
        };
        let prefix = HttpRule {
            methods: vec!["GET".into()],
            ..rule("/v1/*")?
        };
        prefix.validate()?;
        assert!(admits(&prefix, "GET", "/v1/orders", &web));
        assert!(admits(&prefix, "GET", "/v1/", &web));
        assert!(admits(&prefix, "GET", "/v1", &web));
        assert!(!admits(&prefix, "GET", "/v10", &web));
        assert!(!admits(&prefix, "POST", "/v1/orders", &web));
        assert!(!admits(&prefix, "GET", "/admin", &web));

        let exact = rule("/health")?;
        assert!(admits(&exact, "DELETE", "/health", &job));
        assert!(!admits(&exact, "GET", "/health/x", &job));

        let narrowed = HttpRule {
            callers: vec!["workload/web".parse()?],
            headers: [("x-tenant".to_owned(), "*".to_owned())].into(),
            ..rule("/*")?
        };
        narrowed.validate()?;
        assert!(admits(&narrowed, "GET", "/anything", &web));
        assert!(!admits(&narrowed, "GET", "/anything", &job));
        let exact_header = HttpRule {
            headers: [("x-tenant".to_owned(), "red".to_owned())].into(),
            ..rule("/*")?
        };
        assert!(!admits(&exact_header, "GET", "/anything", &web));
        assert_eq!(web.to_string(), "workload/web");
        assert_eq!(job.to_string(), "instance/job");
        Ok(())
    }

    #[test]
    fn test_rules_validate_paths_methods_and_headers_and_parse_the_flag() -> testing::Result {
        for path in ["v1", "/v1//x", "/v1/../x", "/v1/*/x", "/v1*"] {
            assert!(rule(path)?.validate().is_err(), "{path}");
        }

        assert!(
            HttpRule {
                methods: vec!["get".into()],
                ..rule("/")?
            }
            .validate()
            .is_err()
        );
        assert!(
            HttpRule {
                methods: vec!["CONNECT".into()],
                ..rule("/")?
            }
            .validate()
            .is_err()
        );
        assert!(
            HttpRule {
                headers: [(CALLER_HEADER.to_owned(), "*".to_owned())].into(),
                ..rule("/")?
            }
            .validate()
            .is_err()
        );

        let parsed = HttpRule::parse_flag("api:8080 GET,POST /v1/orders/*")?;
        assert_eq!(parsed.methods, ["GET", "POST"]);
        assert_eq!(parsed.path, "/v1/orders/*");
        assert_eq!(HttpRule::parse_flag("api:8080 /")?.methods.len(), 0);
        let narrowed = HttpRule::parse_flag("api:8080 /admin/* instance/ops,workload/web")?;
        assert_eq!(narrowed.methods, [] as [String; 0]);
        assert_eq!(narrowed.callers.len(), 2);
        assert!(HttpRule::parse_flag("api:8080").is_err());
        assert!(HttpRule::parse_flag("api:8080 GET POST /").is_err());
        Ok(())
    }
}
