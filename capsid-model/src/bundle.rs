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
