use std::str::FromStr;

use capsid_core::units::MIB;
use capsid_protocol::{ContentDigest, copy, path};
use serde::{Deserialize, Serialize};

use crate::{
    RegistryReference,
    error::{Error, Result},
};

const MAX_BUNDLES: usize = 4;

// Bundles carry code; data belongs in volumes.
pub const MAX_BYTES: u64 = 64 * MIB;

pub const MAX_ENTRIES: usize = copy::MAX_ENTRIES;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Bundle {
    pub id: ContentDigest,

    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PushRequest {
    pub bundle: ContentDigest,

    pub reference: RegistryReference,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    pub reference: RegistryReference,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "BundleMount"))]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub bundle: ContentDigest,

    pub target: String,
}

impl Mount {
    pub fn validate_all(mounts: &[Self]) -> Result<()> {
        if mounts.len() > MAX_BUNDLES {
            return Err(Error::invalid(format!(
                "an instance takes at most {MAX_BUNDLES} bundles"
            )));
        }

        for (index, mount) in mounts.iter().enumerate() {
            validate_target(&mount.target)?;
            if mounts[..index]
                .iter()
                .any(|other| path::overlap(&other.target, &mount.target))
            {
                return Err(Error::invalid("bundle targets overlap"));
            }
        }
        Ok(())
    }
}

impl FromStr for Mount {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        let (bundle, target) = input
            .split_once(":/")
            .ok_or_else(|| Error::invalid("use --bundle sha256:DIGEST:/target"))?;
        let mount = Self {
            bundle: bundle.parse()?,
            target: format!("/{target}"),
        };
        validate_target(&mount.target)?;
        Ok(mount)
    }
}

// The guest publishes a bundle into an existing parent directory, so the
// target names a new or replaceable directory below one.
fn validate_target(target: &str) -> Result<()> {
    if !path::is_guest_target(target) {
        return Err(Error::invalid("invalid or reserved bundle target"));
    }
    Ok(())
}

pub(crate) fn validate_disjoint<'a>(
    bundles: &[Mount],
    others: impl IntoIterator<Item = &'a str> + Clone,
) -> Result<()> {
    for bundle in bundles {
        if others
            .clone()
            .into_iter()
            .any(|other| path::overlap(&bundle.target, other))
        {
            return Err(Error::invalid(
                "bundle target overlaps a volume or workspace target",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    const DIGEST: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";

    #[test]
    fn test_mounts_parse_a_digest_and_an_absolute_target() -> Result {
        let mount: Mount = format!("{DIGEST}:/app/code").parse()?;
        assert_eq!(mount.bundle.to_string(), DIGEST);
        assert_eq!(mount.target, "/app/code");
        assert!(format!("{DIGEST}:app").parse::<Mount>().is_err());
        assert!("sha256:short:/app".parse::<Mount>().is_err());
        Ok(())
    }

    #[test]
    fn test_targets_reject_reserved_trees_traversal_and_the_root() {
        for target in [
            "/",
            "/proc/x",
            "/run/capsid",
            "/run/capsid/x",
            "/a/../b",
            "/a//b",
        ] {
            assert!(validate_target(target).is_err(), "{target}");
        }
        assert!(validate_target("/run/other").is_ok());
    }

    #[test]
    fn test_bundles_are_limited_and_must_not_overlap() -> Result {
        let mount = |target: &str| -> Result<Mount> {
            Ok(Mount {
                bundle: DIGEST.parse()?,
                target: target.into(),
            })
        };
        assert!(Mount::validate_all(&[mount("/app")?, mount("/app/lib")?]).is_err());
        assert!(Mount::validate_all(&[mount("/a")?, mount("/b")?]).is_ok());
        let many = ["/a", "/b", "/c", "/d", "/e"]
            .into_iter()
            .map(mount)
            .collect::<Result<Vec<_>>>()?;
        assert!(Mount::validate_all(&many).is_err());
        assert!(validate_disjoint(&[mount("/data/code")?], ["/data"]).is_err());
        Ok(())
    }
}
