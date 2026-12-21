use std::{collections::BTreeSet, slice, str::FromStr};

pub(crate) use capsid_protocol::workspace::Access;
use capsid_protocol::{
    path, volume,
    workspace::{MAX_MOUNTS, validate_target},
};
use serde::{Deserialize, Serialize};

use crate::{
    SELECTOR, VolumeId, WorkspaceId,
    error::{Error, Result},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkspaceMountRequest {
    pub workspace: String,

    pub target: String,

    #[serde(default = "default_access")]
    pub access: Access,
}

fn default_access() -> Access {
    Access::ReadOnly
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkspaceMount {
    pub workspace: WorkspaceId,

    pub target: String,

    pub access: Access,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct VolumeMountRequest {
    pub volume: String,

    pub target: String,

    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct VolumeMount {
    pub volume: VolumeId,

    pub target: String,

    pub read_only: bool,
}

impl WorkspaceMountRequest {
    pub fn validate_all(mounts: &[Self]) -> Result<()> {
        validate_workspace_targets(mounts.iter().map(|mount| mount.target.as_str()))?;
        for mount in mounts {
            SELECTOR.validate(&mount.workspace)?;
        }
        Ok(())
    }
}

impl WorkspaceMount {
    pub fn validate_all(mounts: &[Self]) -> Result<()> {
        validate_workspace_targets(mounts.iter().map(|mount| mount.target.as_str()))
    }
}

impl VolumeMountRequest {
    pub fn validate_all(mounts: &[Self]) -> Result<()> {
        volume::validate_targets(mounts.iter().map(|mount| mount.target.as_str()))?;
        let mut volumes = BTreeSet::new();
        for mount in mounts {
            SELECTOR.validate(&mount.volume)?;
            if !volumes.insert(&mount.volume) {
                return Err(Error::invalid("a volume cannot be attached twice"));
            }
        }
        Ok(())
    }
}

impl VolumeMount {
    pub fn validate_all(mounts: &[Self]) -> Result<()> {
        volume::validate_targets(mounts.iter().map(|mount| mount.target.as_str()))?;
        Ok(())
    }
}

fn validate_workspace_targets<'a>(targets: impl IntoIterator<Item = &'a str>) -> Result<()> {
    let mut accepted = Vec::<&str>::new();
    for target in targets {
        validate_target(target)?;
        if accepted.len() >= MAX_MOUNTS || accepted.iter().any(|other| path::overlap(other, target))
        {
            return Err(Error::invalid(
                "workspace targets overlap or exceed the guest mount limit",
            ));
        }

        accepted.push(target);
    }
    Ok(())
}

pub(crate) fn validate_disjoint<'a>(
    workspaces: impl IntoIterator<Item = &'a str>,
    volumes: impl IntoIterator<Item = &'a str> + Clone,
) -> Result<()> {
    for workspace in workspaces {
        if volumes
            .clone()
            .into_iter()
            .any(|volume| path::overlap(workspace, volume))
        {
            return Err(Error::invalid("workspace target overlaps a block volume"));
        }
    }
    Ok(())
}

impl FromStr for WorkspaceMountRequest {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        let (mut workspace, mut target, mut access) = (None, None, None);
        for field in input.split(',') {
            let (key, value) = field.split_once('=').ok_or_else(|| {
                Error::invalid(
                    "use --workspace workspace=NAME,target=/workspaces/path,mode=ro or rw",
                )
            })?;
            match key {
                "workspace" if workspace.is_none() => workspace = Some(value.to_owned()),
                "target" if target.is_none() => target = Some(value.to_owned()),
                "mode" if access.is_none() && matches!(value, "ro" | "rw") => {
                    access = Some(if value == "ro" {
                        Access::ReadOnly
                    } else {
                        Access::ReadWrite
                    });
                }
                _ => {
                    return Err(Error::invalid(
                        "unsupported or duplicate workspace mount field",
                    ));
                }
            }
        }

        let value = Self {
            workspace: workspace
                .ok_or_else(|| Error::invalid("workspace mount requires workspace=NAME"))?,
            target: target.ok_or_else(|| {
                Error::invalid("workspace mount requires target=/workspaces/path")
            })?,
            access: access.unwrap_or(Access::ReadOnly),
        };
        Self::validate_all(slice::from_ref(&value))?;
        Ok(value)
    }
}

impl FromStr for VolumeMountRequest {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        let mut volume = None;
        let mut target = None;
        let mut mode = None;
        for field in input.split(',') {
            let (key, value) = field.split_once('=').ok_or_else(|| {
                Error::invalid("use --mount volume=NAME,target=/directory,mode=rw")
            })?;
            match key {
                "volume" if volume.is_none() => volume = Some(value.to_owned()),
                "target" if target.is_none() => target = Some(value.to_owned()),
                "mode" if mode.is_none() && matches!(value, "rw" | "ro") => {
                    mode = Some(value == "ro");
                }
                _ => {
                    return Err(Error::invalid(
                        "unsupported or duplicate mount field; only named local volumes with rw or ro access are supported",
                    ));
                }
            }
        }

        let mount = Self {
            volume: volume.ok_or_else(|| Error::invalid("mount requires volume=NAME"))?,
            target: target.ok_or_else(|| Error::invalid("mount requires target=/directory"))?,
            read_only: mode.unwrap_or(false),
        };
        Self::validate_all(slice::from_ref(&mount))?;
        Ok(mount)
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_mount_boundary_rejects_host_paths_sharing_duplicates_and_escaping_targets() -> Result {
        for input in [
            "source=/home/user,target=/data",
            "volume=data,target=/data,mode=shared",
            "volume=data,target=/data,shared=true",
            "volume=data,target=/data,mode=ro,mode=rw",
            "volume=data,target=/../data",
            "volume=data,target=/proc/data",
            "volume=data,target=/",
            "volume=data,target=/data//child",
            "volume=data,target=/data/.",
        ] {
            assert!(
                input.parse::<VolumeMountRequest>().is_err(),
                "accepted {input}"
            );
        }
        let good = "volume=data,target=/var/lib/database,mode=ro".parse::<VolumeMountRequest>()?;
        assert!(good.read_only);
        assert!(VolumeMountRequest::validate_all(&[good.clone(), good]).is_err());
        Ok(())
    }

    #[test]
    fn test_workspace_targets_cannot_overlap_block_volumes() {
        assert!(validate_disjoint(["/data/work"], ["/data"]).is_err());
        assert!(validate_disjoint(["/work"], ["/data"]).is_ok());
    }
}
