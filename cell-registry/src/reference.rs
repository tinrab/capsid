use std::{fmt, str::FromStr};

use cell_oci_spec::distribution::{Reference, Selector};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// A validated, normalized registry reference. Schemes and credentials are absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RegistryReference(Reference);

impl RegistryReference {
    /// Registry host and optional port, before Docker Hub's API-host mapping.
    pub fn registry(&self) -> &str {
        self.0
            .registry()
            .map(|registry| registry.as_str())
            .unwrap_or("docker.io")
    }
    /// Repository path within the registry.
    pub fn repository(&self) -> &str {
        self.0.repository().as_str()
    }
    /// Optional immutable digest. A digest takes precedence over a decorative tag.
    pub fn digest(&self) -> Option<&str> {
        self.0.digest().map(|digest| digest.as_str())
    }
    pub(crate) fn host(&self) -> &str {
        match self.registry() {
            "docker.io" => "index.docker.io",
            registry => registry,
        }
    }
    pub(crate) fn selector(&self) -> &str {
        self.digest()
            .or_else(|| self.0.tag().map(|tag| tag.as_str()))
            .unwrap_or("latest")
    }
}

impl fmt::Display for RegistryReference {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(digest) = self.digest() {
            write!(output, "{}/{}@{digest}", self.registry(), self.repository())
        } else {
            write!(
                output,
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
            || value.len() > 512
            || value.contains("://")
            || value.contains(['?', '#', '\\'])
            || value
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err(Error::Invalid("invalid registry reference"));
        }
        let reference = value
            .parse::<Reference>()
            .map_err(|_| Error::Invalid("invalid registry reference"))?;
        if let Some(digest) = reference.digest() {
            digest
                .as_str()
                .parse::<cell_image::ContentDigest>()
                .map_err(|_| Error::Invalid("registry references require a SHA-256 digest"))?;
        }
        let registry = reference
            .registry()
            .map(|registry| registry.as_str())
            .unwrap_or("docker.io")
            .to_ascii_lowercase();
        let registry = match registry.as_str() {
            "index.docker.io" | "registry-1.docker.io" => "docker.io".to_owned(),
            _ => registry,
        };
        let repository =
            if registry == "docker.io" && !reference.repository().as_str().contains('/') {
                format!("library/{}", reference.repository())
            } else {
                reference.repository().as_str().to_owned()
            };
        let selector = match reference.digest() {
            Some(digest) => Selector::Digest(digest.clone()),
            None => Selector::Tag(
                reference.tag().cloned().unwrap_or(
                    "latest"
                        .parse()
                        .map_err(|_| Error::Invalid("invalid default tag"))?,
                ),
            ),
        };
        let normalized = Reference::from_parts(
            Some(
                registry
                    .parse()
                    .map_err(|_| Error::Invalid("invalid registry domain"))?,
            ),
            repository
                .parse()
                .map_err(|_| Error::Invalid("invalid registry repository"))?,
            selector,
        );
        let normalized = Self(normalized);
        if normalized.to_string().len() > 512 {
            return Err(Error::Invalid(
                "normalized registry reference exceeds 512 bytes",
            ));
        }
        Ok(normalized)
    }
}

impl TryFrom<String> for RegistryReference {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}
impl From<RegistryReference> for String {
    fn from(value: RegistryReference) -> Self {
        value.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn normalized_reference_limit_preserves_persisted_round_trips() -> Result<()> {
        let labels: [String; 4] = std::array::from_fn(|_| "a".repeat(63));
        let registry = labels.join(".");
        let maximum = format!("{registry}/{}", "b".repeat(249)).parse::<RegistryReference>()?;
        assert_eq!(maximum.to_string().len(), 512);
        let bytes =
            serde_json::to_vec(&maximum).map_err(|_| Error::Invalid("test serialization"))?;
        assert_eq!(
            serde_json::from_slice::<RegistryReference>(&bytes)
                .map_err(|_| Error::Invalid("test deserialization"))?,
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
    fn normalization_preserves_explicit_registry_and_digest_selection() -> Result<()> {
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
        let saved =
            serde_json::to_string(&canonical).map_err(|_| Error::Invalid("test serialization"))?;
        assert_eq!(
            serde_json::from_str::<RegistryReference>(&saved)
                .map_err(|_| Error::Invalid("test deserialization"))?,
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
