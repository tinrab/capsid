use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{Validate, ValidationError, ValidationKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DigestAlgorithm<'a> {
    Sha256,

    Sha384,

    Sha512,

    Other(&'a str),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest {
    value: Box<str>,
    separator: usize,
}

impl Digest {
    pub fn as_str(&self) -> &str {
        &self.value
    }

    pub fn algorithm(&self) -> DigestAlgorithm<'_> {
        match &self.value[..self.separator] {
            "sha256" => DigestAlgorithm::Sha256,
            "sha384" => DigestAlgorithm::Sha384,
            "sha512" => DigestAlgorithm::Sha512,
            other => DigestAlgorithm::Other(other),
        }
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct DescriptorSize(u64);

impl DescriptorSize {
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
