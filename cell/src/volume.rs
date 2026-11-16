use std::{collections::BTreeSet, fmt, io, slice, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::domain::{
    AttemptId, InstanceId, NodeId, RequestId, Runtime, VolumeId, WorkloadId, WorkspaceId,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    pub request_id: RequestId,

    pub spec: VolumeSpec,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,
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
pub struct MountRequest {
    pub volume: String,

    pub target: String,

    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub volume: VolumeId,

    pub target: String,

    pub read_only: bool,
}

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
#[serde(rename_all = "kebab-case")]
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
            Self::Ext4Quota => "ext4-quota",
        })
    }
}

impl FromStr for Filesystem {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        match value {
            "ext4" => Ok(Self::Ext4),
            "ext4-quota" => Ok(Self::Ext4Quota),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected ext4 or ext4-quota",
            )),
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
    pub fn validate(&self) -> io::Result<()> {
        validate_name(&self.name)?;
        if self.runtime == Runtime::Docker
            && (self.uid != 0 || self.gid != 0 || self.filesystem != Filesystem::Ext4)
        {
            return Err(io::Error::other(
                "docker volumes start root-owned and support no filesystem options",
            ));
        }

        if self.filesystem == Filesystem::Ext4Quota
            && (self.uid != 0 || self.gid != 0 || self.size_mib < 128)
        {
            return Err(io::Error::other(
                "quota storage requires at least 128 MiB and root ownership",
            ));
        }

        if !(MIN_SIZE_MIB..=MAX_SIZE_MIB).contains(&self.size_mib)
            || self.uid == u32::MAX
            || self.gid == u32::MAX
        {
            return Err(io::Error::other(
                "volume requires 32 MiB to 1 TiB and valid numeric uid/gid",
            ));
        }
        Ok(())
    }
}

pub fn validate_selector(target: &str) -> io::Result<()> {
    if target.parse::<VolumeId>().is_err() {
        validate_name(target)?;
    }
    Ok(())
}

pub fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        || name.parse::<VolumeId>().is_ok()
    {
        return Err(io::Error::other(
            "volume names require 1 to 64 letters, digits, underscores, or hyphens; UUIDs select immutable IDs",
        ));
    }
    Ok(())
}

pub use cell_protocol::volume::validate_targets;

impl MountRequest {
    pub fn validate_all(mounts: &[Self]) -> io::Result<()> {
        validate_targets(mounts.iter().map(|mount| mount.target.as_str()))?;
        let mut volumes = BTreeSet::new();
        for mount in mounts {
            validate_selector(&mount.volume)?;
            if !volumes.insert(&mount.volume) {
                return Err(io::Error::other("a volume cannot be attached twice"));
            }
        }
        Ok(())
    }
}

impl FromStr for MountRequest {
    type Err = io::Error;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let mut volume = None;
        let mut target = None;
        let mut mode = None;
        for field in input.split(',') {
            let (key, value) = field.split_once('=').ok_or_else(|| {
                io::Error::other("use --mount volume=NAME,target=/directory,mode=rw")
            })?;
            match key {
                "volume" if volume.is_none() => volume = Some(value.to_owned()),
                "target" if target.is_none() => target = Some(value.to_owned()),
                "mode" if mode.is_none() && matches!(value, "rw" | "ro") => {
                    mode = Some(value == "ro")
                }
                _ => {
                    return Err(io::Error::other(
                        "unsupported or duplicate mount field; only named local volumes with rw or ro access are supported",
                    ));
                }
            }
        }

        let mount = Self {
            volume: volume.ok_or_else(|| io::Error::other("mount requires volume=NAME"))?,
            target: target.ok_or_else(|| io::Error::other("mount requires target=/directory"))?,
            read_only: mode.unwrap_or(false),
        };
        Self::validate_all(slice::from_ref(&mount))?;
        Ok(mount)
    }
}

pub fn parse_size(value: &str) -> io::Result<u64> {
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
    Err(io::Error::other(
        "volume size requires an integer MiB, GiB, or TiB value between 32MiB and 1TiB",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mount_boundary_rejects_host_paths_sharing_duplicates_and_escaping_targets()
    -> io::Result<()> {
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
            assert!(input.parse::<MountRequest>().is_err(), "accepted {input}");
        }
        let good = "volume=data,target=/var/lib/database,mode=ro".parse::<MountRequest>()?;
        assert!(good.read_only);
        assert!(MountRequest::validate_all(&[good.clone(), good]).is_err());
        assert!(validate_targets(["/data", "/data/child"]).is_err());
        assert!(validate_targets(["/data", "/database"]).is_ok());
        Ok(())
    }

    #[test]
    fn test_capacity_parser_rejects_ambiguous_overflowing_or_out_of_range_sizes() -> io::Result<()>
    {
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
