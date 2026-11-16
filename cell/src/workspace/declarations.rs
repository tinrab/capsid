use std::{io, slice, str::FromStr};

use serde::{Deserialize, Serialize};

use super::Access;
use crate::{
    domain::{self, WorkspaceId},
    error::Error,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MountRequest {
    pub workspace: String,

    pub target: String,

    #[serde(default = "read_only")]
    pub access: Access,
}

fn read_only() -> Access {
    Access::ReadOnly
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub workspace: WorkspaceId,

    pub target: String,

    pub access: Access,
}

impl MountRequest {
    pub fn validate_all(mounts: &[Self]) -> io::Result<()> {
        validate_targets(mounts.iter().map(|value| value.target.as_str()))?;
        for mount in mounts {
            domain::validate_instance_selector(&mount.workspace)?;
        }
        Ok(())
    }
}

impl Mount {
    pub(crate) fn validate_all(mounts: &[Self]) -> io::Result<()> {
        validate_targets(mounts.iter().map(|value| value.target.as_str()))
    }
}

fn validate_targets<'a>(targets: impl IntoIterator<Item = &'a str>) -> io::Result<()> {
    let mut accepted = Vec::<&str>::new();
    for target in targets {
        cell_protocol::workspace::validate_target(target)?;
        if accepted.len() >= cell_protocol::workspace::MAX_MOUNTS
            || accepted
                .iter()
                .any(|other| cell_protocol::workspace::targets_overlap(other, target))
        {
            return Err(io::Error::other(
                "workspace targets overlap or exceed the guest mount limit",
            ));
        }

        accepted.push(target);
    }
    Ok(())
}

impl FromStr for MountRequest {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self, Error> {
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
