use std::{fmt, str::FromStr};

use capsid_oci_spec::distribution::{Reference, Registry, Selector, Tag};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    SecretName, Validate,
    error::{Error, Result},
};

pub(crate) const MAX_REFERENCE_BYTES: usize = 512;

// The registry logins a project keeps.
pub const MAX_REGISTRY_LOGINS: u64 = 64;

const MAX_USERNAME_BYTES: usize = 256;

const DOCKER_HUB: &str = "docker.io";

const DEFAULT_TAG: &str = "latest";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryReference(Reference);

capsid_core::text_serde!(RegistryReference);

impl RegistryReference {
    pub fn registry(&self) -> &str {
        self.0.registry().map_or(DOCKER_HUB, Registry::as_str)
    }

    pub fn repository(&self) -> &str {
        self.0.repository().as_str()
    }

    pub fn digest(&self) -> Option<&str> {
        self.0.digest().map(capsid_oci_spec::Digest::as_str)
    }

    pub fn host(&self) -> &str {
        match self.registry() {
            DOCKER_HUB => "index.docker.io",
            registry => registry,
        }
    }

    pub fn selector(&self) -> &str {
        self.digest()
            .or_else(|| self.0.tag().map(Tag::as_str))
            .unwrap_or(DEFAULT_TAG)
    }
}

impl fmt::Display for RegistryReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(digest) = self.digest() {
            write!(
                formatter,
                "{}/{}@{digest}",
                self.registry(),
                self.repository()
            )
        } else {
            write!(
                formatter,
                "{}/{}:{}",
                self.registry(),
                self.repository(),
                self.selector()
            )
        }
    }
}

impl FromStr for RegistryReference {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value.is_empty()
            || value.len() > MAX_REFERENCE_BYTES
            || value.contains("://")
            || value.contains(['?', '#', '\\'])
            || value
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err(Error::invalid("invalid registry reference"));
        }

        // It would name a repository `sha256` with a tag.
        if value.parse::<ContentDigest>().is_ok() {
            return Err(Error::invalid("a digest alone names no repository"));
        }

        let reference = value.parse::<Reference>()?;
        if let Some(digest) = reference.digest() {
            ContentDigest::try_from(digest)?;
        }

        let registry = reference
            .registry()
            .map_or(DOCKER_HUB, Registry::as_str)
            .to_ascii_lowercase();
        let registry = match registry.as_str() {
            "index.docker.io" | "registry-1.docker.io" => DOCKER_HUB.to_owned(),
            _ => registry,
        };
        let repository = if registry == DOCKER_HUB && !reference.repository().as_str().contains('/')
        {
            format!("library/{}", reference.repository())
        } else {
            reference.repository().as_str().to_owned()
        };
        let selector = match reference.digest() {
            Some(digest) => Selector::Digest(digest.clone()),
            None => Selector::Tag(match reference.tag() {
                Some(tag) => tag.clone(),
                None => DEFAULT_TAG.parse()?,
            }),
        };
        let normalized =
            Reference::from_parts(Some(registry.parse()?), repository.parse()?, selector);
        let normalized = Self(normalized);
        if normalized.to_string().len() > MAX_REFERENCE_BYTES {
            return Err(Error::invalid(format!(
                "normalized registry reference exceeds {MAX_REFERENCE_BYTES} bytes"
            )));
        }
        Ok(normalized)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RegistryLogin {
    pub registry: String,

    pub username: String,

    pub secret: SecretName,
}

impl Validate for RegistryLogin {
    fn validate(&self) -> Result<()> {
        if self.username.is_empty()
            || self.username.len() > MAX_USERNAME_BYTES
            || self.username.contains([':', '\0', '\n'])
        {
            return Err(Error::invalid(format!(
                "a registry username is 1 to {MAX_USERNAME_BYTES} bytes, without a colon or a line break"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RegistryLogoutRequest {
    pub registry: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_references_refuse_credentials() {
        for invalid in ["user:secret@registry/image", "repo?token=secret"] {
            assert!(invalid.parse::<RegistryReference>().is_err(), "{invalid}");
        }
    }
}
