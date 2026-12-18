// Store paths (`protocols/store-path.md`): `/nix/store/`, a 20-byte digest
// in nix32, a hyphen, and the name.

use std::fmt;

use crate::{Error, Result, nix32};

pub const STORE: &str = "/nix/store";

const DIGEST_BYTES: usize = 20;

const MAX_NAME_BYTES: usize = 211;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorePath {
    digest: String,

    name: String,
}

impl StorePath {
    // A full path under `/nix/store`, or the base name the cache's
    // `References` lists.
    pub fn parse(text: &str) -> Result<Self> {
        let base = text
            .strip_prefix(STORE)
            .map_or(Some(text), |rest| rest.strip_prefix('/'))
            .ok_or_else(|| Error::invalid(format!("{text:?} is not a store path")))?;
        let (digest, name) = base
            .split_once('-')
            .ok_or_else(|| Error::invalid(format!("{text:?} is not a store path")))?;
        nix32::decode(digest, DIGEST_BYTES)?;
        let valid = !name.is_empty()
            && name.len() <= MAX_NAME_BYTES
            && !name.starts_with('.')
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"+-._?=".contains(&byte));
        if !valid {
            return Err(Error::invalid(format!(
                "{text:?} has no valid store path name"
            )));
        }
        Ok(Self {
            digest: digest.to_owned(),
            name: name.to_owned(),
        })
    }

    // What a cache names the path's `.narinfo` by.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn base_name(&self) -> String {
        format!("{}-{}", self.digest, self.name)
    }
}

impl fmt::Display for StorePath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{STORE}/{}-{}", self.digest, self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_store_paths_parse_whole_or_by_base_name() -> Result<()> {
        let path = StorePath::parse("/nix/store/5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender-5.0.1")?;
        assert_eq!(path.digest(), "5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i");
        assert_eq!(path.name(), "blender-5.0.1");
        assert_eq!(
            StorePath::parse("5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender-5.0.1")?,
            path
        );
        assert_eq!(
            path.to_string(),
            "/nix/store/5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender-5.0.1"
        );

        for wrong in [
            "/gnu/store/5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender",
            "5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i",
            "5a5yqpj3v6m5fgknz3bkfrph0d4wxl9e-blender",
            "5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-.hidden",
            "5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-a/b",
            "5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-",
        ] {
            assert!(StorePath::parse(wrong).is_err(), "{wrong}");
        }
        Ok(())
    }
}
