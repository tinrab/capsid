pub(crate) mod controller;
mod provision;
pub(crate) mod remote;

use std::{
    fmt,
    path::{Path, PathBuf},
    str::FromStr,
};

pub(crate) use controller::Controller;
pub use provision::provision;
use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AttemptId, InstanceId, NAME, NodeId, RequestId, Runtime, VolumeId, WorkloadId, WorkspaceId,
    },
    error::{Error, Result},
};

const EXT4_MAGIC: u64 = 0xef53;
const XFS_MAGIC: u64 = 0x5846_5342;
const BTRFS_MAGIC: u64 = 0x9123_683e;

pub(crate) fn directory(root: &Path, id: VolumeId) -> PathBuf {
    root.join("volumes").join(id.to_string())
}

pub(crate) fn check_backend(path: &Path) -> Result<()> {
    match rustix::fs::statfs(path)?.f_type as u64 {
        EXT4_MAGIC | XFS_MAGIC | BTRFS_MAGIC => Ok(()),
        _ => Err(Error::unsupported(
            "named local volumes require ext4, XFS, or Btrfs storage; shared, volatile, and unqualified filesystem backends are unsupported",
        )),
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    pub request_id: RequestId,

    pub spec: VolumeSpec,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Inspection {
    pub volume: Volume,

    pub ownership: Ownership,

    pub instances: Vec<InstanceId>,

    pub runs: Vec<RequestId>,

    #[serde(default)]
    pub workloads: Vec<WorkloadId>,

    pub workspaces: Vec<WorkspaceId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Ownership {
    RemoteUnknown { worker: NodeId },

    Available,

    Reserved { attempt: AttemptId },

    Starting { attempt: AttemptId },

    Running { attempt: AttemptId },

    Uncertain { attempt: AttemptId },

    Removed,
}

pub(crate) const MAX_PROVISIONING_JOBS: usize = 2;

pub const MIN_SIZE_MIB: u64 = 32;

pub const MAX_SIZE_MIB: u64 = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeSpec {
    pub name: String,

    pub size_mib: u64,

    pub uid: u32,

    pub gid: u32,

    #[serde(default)]
    pub filesystem: Filesystem,

    #[serde(default)]
    pub runtime: Runtime,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Filesystem {
    #[default]
    Ext4,

    Ext4Quota,
}

impl Filesystem {
    pub(crate) fn mkfs_options(self) -> &'static [&'static str] {
        match self {
            Self::Ext4 => &[],
            Self::Ext4Quota => &["-O", "quota", "-m", "10", "-i", "16384"],
        }
    }
}

impl fmt::Display for Filesystem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Ext4 => "ext4",
            Self::Ext4Quota => "ext4_quota",
        })
    }
}

impl FromStr for Filesystem {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "ext4" => Ok(Self::Ext4),
            "ext4_quota" => Ok(Self::Ext4Quota),
            _ => Err(Error::invalid("expected ext4 or ext4_quota")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum VolumeState {
    Creating,

    Ready,

    Failed { reason: String },

    Deleting,

    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Volume {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    pub id: VolumeId,

    pub request_id: RequestId,

    pub attempt: AttemptId,

    pub spec: VolumeSpec,

    pub state: VolumeState,
}

impl VolumeSpec {
    pub fn validate(&self) -> Result<()> {
        NAME.validate(&self.name)?;
        if self.runtime == Runtime::Docker
            && (self.uid != 0 || self.gid != 0 || self.filesystem != Filesystem::Ext4)
        {
            return Err(Error::invalid(
                "docker volumes start root-owned and support no filesystem options",
            ));
        }

        if self.filesystem == Filesystem::Ext4Quota
            && (self.uid != 0 || self.gid != 0 || self.size_mib < 128)
        {
            return Err(Error::invalid(
                "quota storage requires at least 128 MiB and root ownership",
            ));
        }

        if !(MIN_SIZE_MIB..=MAX_SIZE_MIB).contains(&self.size_mib)
            || self.uid == u32::MAX
            || self.gid == u32::MAX
        {
            return Err(Error::invalid(
                "volume requires 32 MiB to 1 TiB and valid numeric uid/gid",
            ));
        }
        Ok(())
    }
}

pub fn parse_size(value: &str) -> Result<u64> {
    for (unit, multiplier) in [("MiB", 1), ("GiB", 1024), ("TiB", 1024 * 1024)] {
        if let Some(number) = value.strip_suffix(unit) {
            let size = number
                .parse::<u64>()
                .ok()
                .and_then(|number| number.checked_mul(multiplier));
            if let Some(size) = size.filter(|size| (MIN_SIZE_MIB..=MAX_SIZE_MIB).contains(size)) {
                return Ok(size);
            }
        }
    }
    Err(Error::invalid(
        "volume size requires an integer MiB, GiB, or TiB value between 32MiB and 1TiB",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_capacity_parser_rejects_ambiguous_overflowing_or_out_of_range_sizes() -> Result<()> {
        assert_eq!(parse_size("10GiB")?, 10240);
        assert_eq!(parse_size("1TiB")?, MAX_SIZE_MIB);
        for value in [
            "10",
            "31MiB",
            "1.5GiB",
            "2TiB",
            "18446744073709551615GiB",
            "-1GiB",
        ] {
            assert!(parse_size(value).is_err(), "accepted {value}");
        }
        Ok(())
    }
}
