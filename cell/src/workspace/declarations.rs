//! Initial workspace selections, with names resolved before deferred execution.

use std::io;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use super::Access;
use crate::domain::WorkspaceId;

/// Original workspace selection for CLI input and workload declarations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MountRequest {
    /// Workspace name or immutable identity; host paths are never accepted.
    pub workspace: String,
    /// Absolute path beneath the reserved workspace tree.
    pub target: String,
    /// Explicit server-enforced access, read-only by default.
    #[serde(default = "read_only")]
    pub access: Access,
}

fn read_only() -> Access {
    Access::ReadOnly
}

/// Workspace identity pinned before image acquisition or job dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    /// Immutable allocation, independent of later name reuse.
    pub workspace: WorkspaceId,
    /// Exact required application target.
    pub target: String,
    /// Required server-enforced access mode.
    pub access: Access,
}

impl MountRequest {
    /// Bound requests and reject invalid selectors and conflicting targets.
    pub fn validate_all(mounts: &[Self]) -> io::Result<()> {
        validate_targets(mounts.iter().map(|value| value.target.as_str()))?;
        for mount in mounts {
            crate::domain::validate_instance_selector(&mount.workspace)?;
        }
        Ok(())
    }
}

impl Mount {
    /// Validate a resolved set independently of its original mutable names.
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
    type Err = io::Error;

    fn from_str(input: &str) -> io::Result<Self> {
        let (mut workspace, mut target, mut access) = (None, None, None);
        for field in input.split(',') {
            let (key, value) = field.split_once('=').ok_or_else(|| {
                io::Error::other(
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
                    return Err(io::Error::other(
                        "unsupported or duplicate workspace mount field",
                    ));
                }
            }
        }
        let value = Self {
            workspace: workspace
                .ok_or_else(|| io::Error::other("workspace mount requires workspace=NAME"))?,
            target: target.ok_or_else(|| {
                io::Error::other("workspace mount requires target=/workspaces/path")
            })?,
            access: access.unwrap_or(Access::ReadOnly),
        };
        Self::validate_all(std::slice::from_ref(&value))?;
        Ok(value)
    }
}
