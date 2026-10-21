//! Validated content identifiers and descriptor sizes.
use crate::{Validate, ValidationError, ValidationKind};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};

/// Recognized digest algorithms. Parsing does not imply verification support.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DigestAlgorithm<'a> {
    /// SHA-256, encoded as 64 lowercase hexadecimal characters.
    Sha256,
    /// SHA-384, encoded as 96 lowercase hexadecimal characters.
    Sha384,
    /// SHA-512, encoded as 128 lowercase hexadecimal characters.
    Sha512,
    /// A syntactically valid extension algorithm.
    Other(&'a str),
}

/// A validated OCI `algorithm:encoded` identifier, stored once.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest {
    value: Box<str>,
    separator: usize,
}

impl Digest {
    /// Exact validated wire representation.
    pub fn as_str(&self) -> &str {
        &self.value
    }
    /// The algorithm, borrowing unfamiliar names from this identifier.
    pub fn algorithm(&self) -> DigestAlgorithm<'_> {
        match &self.value[..self.separator] {
            "sha256" => DigestAlgorithm::Sha256,
            "sha384" => DigestAlgorithm::Sha384,
            "sha512" => DigestAlgorithm::Sha512,
            other => DigestAlgorithm::Other(other),
        }
    }
    /// Algorithm-specific encoded value without its prefix.
    pub fn encoded(&self) -> &str {
        &self.value[self.separator + 1..]
    }
}

impl FromStr for Digest {
    type Err = ValidationError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = || ValidationError::new(ValidationKind::Invalid, "invalid OCI digest");
        let (algorithm, encoded) = value.split_once(':').ok_or_else(invalid)?;
        if algorithm.split(['+', '.', '_', '-']).any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        }) || encoded.is_empty()
            || !encoded
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"=_-".contains(&c))
        {
            return Err(invalid());
        }
        let length = match algorithm {
            "sha256" => Some(64),
            "sha384" => Some(96),
            "sha512" => Some(128),
            _ => None,
        };
        if length.is_some_and(|len| {
            encoded.len() != len
                || !encoded
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        }) {
            return Err(invalid());
        }
        Ok(Self {
            value: value.into(),
            separator: algorithm.len(),
        })
    }
}
impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}
impl AsRef<str> for Digest {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}
impl Serialize for Digest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}
impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        String::deserialize(decoder)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
impl Validate for Digest {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}

/// A digest restricted to SHA-256, serialized with its algorithm prefix.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Sha256Digest(Digest);
impl Sha256Digest {
    /// Check a bare lowercase hexadecimal hash without accepting other encodings.
    pub fn from_hex(hex: &str) -> Result<Self, ValidationError> {
        format!("sha256:{hex}").parse()
    }
    /// Bare lowercase hexadecimal hash, safe as a single path component.
    pub fn hex(&self) -> &str {
        self.0.encoded()
    }
    /// Borrow the generic digest without reparsing or allocation.
    pub fn as_digest(&self) -> &Digest {
        &self.0
    }
}
impl TryFrom<Digest> for Sha256Digest {
    type Error = ValidationError;
    fn try_from(value: Digest) -> Result<Self, Self::Error> {
        if value.algorithm() != DigestAlgorithm::Sha256 {
            return Err(ValidationError::new(
                ValidationKind::Invalid,
                "expected a SHA-256 digest",
            ));
        }
        Ok(Self(value))
    }
}
impl From<Sha256Digest> for Digest {
    fn from(value: Sha256Digest) -> Self {
        value.0
    }
}
impl FromStr for Sha256Digest {
    type Err = ValidationError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse::<Digest>()?.try_into()
    }
}
impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl<'de> Deserialize<'de> for Sha256Digest {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        Digest::deserialize(decoder)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}
impl Validate for Sha256Digest {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}

/// A nonnegative byte count that fits OCI's signed 64-bit descriptor format.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct DescriptorSize(u64);
impl DescriptorSize {
    /// Byte count, without truncation or a signed cast.
    pub const fn get(self) -> u64 {
        self.0
    }
}
impl TryFrom<u64> for DescriptorSize {
    type Error = ValidationError;
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value > i64::MAX as u64 {
            return Err(ValidationError::new(
                ValidationKind::OutOfRange,
                "descriptor size exceeds int64",
            ));
        }
        Ok(Self(value))
    }
}
impl From<DescriptorSize> for u64 {
    fn from(value: DescriptorSize) -> Self {
        value.get()
    }
}
impl<'de> Deserialize<'de> for DescriptorSize {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        Self::try_from(u64::deserialize(decoder)?).map_err(serde::de::Error::custom)
    }
}
impl Validate for DescriptorSize {
    fn validate(&self) -> Result<(), ValidationError> {
        Ok(())
    }
}
