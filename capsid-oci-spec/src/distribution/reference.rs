use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{Digest, Validate, ValidationError};

macro_rules! checked_string {
    ($name:ident, $validate:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub struct $name(String);
        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl FromStr for $name {
            type Err = ValidationError;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                $validate(value)?;
                Ok(Self(value.to_owned()))
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                out.write_str(self.as_str())
            }
        }
        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
                String::deserialize(decoder)?
                    .parse()
                    .map_err(serde::de::Error::custom)
            }
        }
        impl Validate for $name {
            fn validate(&self) -> Result<(), ValidationError> {
                Ok(())
            }
        }
    };
}

// A lowercase repository path, without a registry or selector.
checked_string!(RepositoryName, repository_valid);

// An ASCII distribution tag of at most 128 bytes.
checked_string!(Tag, tag_valid);

// An explicit registry domain, address with port, or localhost.
checked_string!(Registry, registry_valid);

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
        value[1..end]
            .parse::<std::net::Ipv6Addr>()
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(registry) = &self.registry {
            write!(out, "{registry}/")?;
        }

        self.repository.fmt(out)?;
        if let Some(tag) = self.tag() {
            write!(out, ":{tag}")?;
        }

        if let Some(digest) = self.digest() {
            write!(out, "@{digest}")?;
        }
        Ok(())
    }
}

impl Serialize for Reference {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Reference {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        String::deserialize(decoder)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl Validate for Reference {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}
