use std::{fmt, net::Ipv6Addr, str::FromStr};

use capsid_core::string_newtype;
use serde::{Deserialize, Serialize};

use crate::{Digest, Validate, ValidationError};

string_newtype! {
    // A lowercase repository path, without a registry or selector.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub struct RepositoryName(String);
    error = ValidationError;
}

impl RepositoryName {
    pub fn create(value: impl Into<String>) -> Result<Self, ValidationError> {
        let value = value.into();
        repository_valid(&value)?;
        Ok(Self(value))
    }
}

// Valid by construction.
impl Validate for RepositoryName {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}

string_newtype! {
    // An ASCII distribution tag of at most 128 bytes.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub struct Tag(String);
    error = ValidationError;
}

impl Tag {
    pub fn create(value: impl Into<String>) -> Result<Self, ValidationError> {
        let value = value.into();
        tag_valid(&value)?;
        Ok(Self(value))
    }
}

// Valid by construction.
impl Validate for Tag {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}

string_newtype! {
    // An explicit registry domain, address with port, or localhost.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub struct Registry(String);
    error = ValidationError;
}

impl Registry {
    pub fn create(value: impl Into<String>) -> Result<Self, ValidationError> {
        let value = value.into();
        registry_valid(&value)?;
        Ok(Self(value))
    }
}

// Valid by construction.
impl Validate for Registry {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}

fn tag_valid(value: &str) -> Result<(), ValidationError> {
    let first = value.as_bytes().first().copied();
    if value.len() > 128
        || !first.is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_')
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
    {
        return Err(ValidationError::invalid("invalid ASCII distribution tag"));
    }
    Ok(())
}

fn repository_valid(value: &str) -> Result<(), ValidationError> {
    if value.is_empty() || value.len() > 255 {
        return Err(ValidationError::invalid(
            "repository path must contain 1 through 255 bytes",
        ));
    }

    for part in value.split('/') {
        let bytes = part.as_bytes();
        let mut index = 0;
        let atom = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
        if bytes.first().is_none_or(|c| !atom(*c)) {
            return Err(ValidationError::invalid(
                "invalid lowercase repository component",
            ));
        }
        while index < bytes.len() {
            if atom(bytes[index]) {
                index += 1;
                continue;
            }

            match bytes[index] {
                b'.' => index += 1,
                b'_' => {
                    index += 1;
                    if bytes.get(index) == Some(&b'_') {
                        index += 1;
                    }
                }
                b'-' => {
                    while bytes.get(index) == Some(&b'-') {
                        index += 1;
                    }
                }
                _ => return Err(ValidationError::invalid("invalid repository separator")),
            }
            if bytes.get(index).is_none_or(|c| !atom(*c)) {
                return Err(ValidationError::invalid(
                    "repository separator must precede a name",
                ));
            }
        }
    }
    Ok(())
}

fn explicit_registry(value: &str) -> bool {
    value.eq_ignore_ascii_case("localhost") || value.contains(['.', ':'])
}

fn registry_valid(value: &str) -> Result<(), ValidationError> {
    if !explicit_registry(value) || !value.is_ascii() {
        return Err(ValidationError::invalid(
            "registry requires a domain, port, or localhost",
        ));
    }

    let (host, port) = if value.starts_with('[') {
        let end = value
            .find(']')
            .ok_or_else(|| ValidationError::invalid("invalid bracketed registry address"))?;
        // no-slop-allow: no-discarded-error -- the parser says no more than that it is no address
        value[1..end]
            .parse::<Ipv6Addr>()
            .map_err(|_| ValidationError::invalid("invalid IPv6 registry address"))?;
        let suffix = &value[end + 1..];
        (
            &value[..=end],
            if suffix.is_empty() {
                None
            } else {
                Some(
                    suffix
                        .strip_prefix(':')
                        .ok_or_else(|| ValidationError::invalid("invalid registry port"))?,
                )
            },
        )
    } else {
        match value.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (value, None),
        }
    };
    if port.is_some_and(|port| port.is_empty() || !port.bytes().all(|c| c.is_ascii_digit())) {
        return Err(ValidationError::invalid("invalid registry port"));
    }

    if !host.starts_with('[')
        && host.split('.').any(|label| {
            label.is_empty()
                || label
                    .as_bytes()
                    .first()
                    .is_none_or(|c| !c.is_ascii_alphanumeric())
                || label
                    .as_bytes()
                    .last()
                    .is_none_or(|c| !c.is_ascii_alphanumeric())
                || !label
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
    {
        return Err(ValidationError::invalid("invalid registry domain"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Selector {
    Unspecified,

    Tag(Tag),

    Digest(Digest),

    TagAndDigest { tag: Tag, digest: Digest },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Reference {
    registry: Option<Registry>,

    repository: RepositoryName,

    selector: Selector,
}

impl Reference {
    pub fn from_parts(
        registry: Option<Registry>,
        repository: RepositoryName,
        selector: Selector,
    ) -> Self {
        Self {
            registry,
            repository,
            selector,
        }
    }

    pub fn registry(&self) -> Option<&Registry> {
        self.registry.as_ref()
    }

    pub fn repository(&self) -> &RepositoryName {
        &self.repository
    }

    pub fn selector(&self) -> &Selector {
        &self.selector
    }

    pub fn tag(&self) -> Option<&Tag> {
        match &self.selector {
            Selector::Tag(tag) | Selector::TagAndDigest { tag, .. } => Some(tag),
            _ => None,
        }
    }

    pub fn digest(&self) -> Option<&Digest> {
        match &self.selector {
            Selector::Digest(digest) | Selector::TagAndDigest { digest, .. } => Some(digest),
            _ => None,
        }
    }
}

impl FromStr for Reference {
    type Err = ValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (name, digest) = match value.split_once('@') {
            Some((name, digest)) => (name, Some(digest.parse::<Digest>()?)),
            None => (value, None),
        };
        let last_slash = name.rfind('/');
        let (name, tag) = match name.rfind(':') {
            Some(colon) if last_slash.is_none_or(|slash| colon > slash) && !name.contains(']') => {
                (&name[..colon], Some(name[colon + 1..].parse::<Tag>()?))
            }
            Some(colon) if last_slash.is_some_and(|slash| colon > slash) => {
                (&name[..colon], Some(name[colon + 1..].parse::<Tag>()?))
            }
            _ => (name, None),
        };
        let (registry, repository) = match name.split_once('/') {
            Some((first, rest)) if explicit_registry(first) => (Some(first.parse()?), rest),
            _ => (None, name),
        };
        let selector = match (tag, digest) {
            (None, None) => Selector::Unspecified,
            (Some(tag), None) => Selector::Tag(tag),
            (None, Some(digest)) => Selector::Digest(digest),
            (Some(tag), Some(digest)) => Selector::TagAndDigest { tag, digest },
        };
        Ok(Self::from_parts(registry, repository.parse()?, selector))
    }
}

impl fmt::Display for Reference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(registry) = &self.registry {
            write!(formatter, "{registry}/")?;
        }

        self.repository.fmt(formatter)?;
        if let Some(tag) = self.tag() {
            write!(formatter, ":{tag}")?;
        }

        if let Some(digest) = self.digest() {
            write!(formatter, "@{digest}")?;
        }
        Ok(())
    }
}

impl TryFrom<String> for Reference {
    type Error = ValidationError;

    fn try_from(value: String) -> Result<Self, ValidationError> {
        value.parse()
    }
}

impl From<Reference> for String {
    fn from(reference: Reference) -> Self {
        reference.to_string()
    }
}

impl Validate for Reference {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}
