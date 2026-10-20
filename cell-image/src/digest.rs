use std::{
    fmt,
    io::{self, Read},
    str::FromStr,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

/// A validated SHA-256 identity. Its hash is safe to use as a path component.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ContentDigest(String);

impl ContentDigest {
    /// Hash a stream without retaining its bytes in memory.
    pub fn read(mut source: impl Read) -> io::Result<Self> {
        let mut hasher = Sha256::new();
        io::copy(&mut source, &mut hasher)?;
        Ok(Self(format!("{:x}", hasher.finalize())))
    }

    /// Lowercase hexadecimal hash, without the algorithm prefix.
    pub fn hex(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ContentDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "sha256:{}", self.0)
    }
}

impl FromStr for ContentDigest {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let hash = value
            .strip_prefix("sha256:")
            .ok_or("only sha256 digests are supported")?;
        if !cell_protocol::digest::is_sha256_hex(hash) {
            return Err("invalid sha256 digest".to_owned());
        }
        Ok(Self(hash.to_owned()))
    }
}

impl Serialize for ContentDigest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ContentDigest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
