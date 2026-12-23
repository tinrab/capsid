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
    use std::array;

    use capsid_core::testing;

    use super::*;

    #[test]
    fn test_normalized_reference_limit_preserves_persisted_round_trips() -> testing::Result {
        let labels: [String; 4] = array::from_fn(|_| "a".repeat(63));
        let registry = labels.join(".");
        let maximum = format!("{registry}/{}", "b".repeat(249)).parse::<RegistryReference>()?;
        assert_eq!(maximum.to_string().len(), 512);
        let bytes = serde_json::to_vec(&maximum)?;
        assert_eq!(
            serde_json::from_slice::<RegistryReference>(&bytes)?,
            maximum
        );
        assert!(
            format!("{registry}/{}", "b".repeat(250))
                .parse::<RegistryReference>()
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_normalization_preserves_explicit_registry_and_digest_selection() -> testing::Result {
        assert_eq!(
            "alpine".parse::<RegistryReference>()?.to_string(),
            "docker.io/library/alpine:latest"
        );
        assert_eq!(
            "team/app:v2".parse::<RegistryReference>()?.to_string(),
            "docker.io/team/app:v2"
        );
        assert_eq!(
            "localhost:5000/team/app"
                .parse::<RegistryReference>()?
                .to_string(),
            "localhost:5000/team/app:latest"
        );
        let source = format!("docker.io/library/alpine:old@sha256:{}", "a".repeat(64));
        assert_eq!(
            source.parse::<RegistryReference>()?.to_string(),
            format!("docker.io/library/alpine@sha256:{}", "a".repeat(64))
        );
        let canonical = source.parse::<RegistryReference>()?;
        let saved = serde_json::to_string(&canonical)?;
        assert_eq!(
            serde_json::from_str::<RegistryReference>(&saved)?,
            canonical
        );
        assert_eq!(
            "registry-1.docker.io/alpine"
                .parse::<RegistryReference>()?
                .to_string(),
            "docker.io/library/alpine:latest"
        );
        for invalid in [
            "https://registry/image",
            "user:secret@registry/image",
            "repo?token=secret",
            "Uppercase/Repo",
            "repo@sha512:deadbeef",
            "repo\n",
        ] {
            assert!(invalid.parse::<RegistryReference>().is_err(), "{invalid}");
        }
        Ok(())
    }
}
