//! Named local storage identities, requests, and immutable attachment settings.

use std::{collections::BTreeSet, fmt, io, slice, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::domain::{
    AttemptId, InstanceId, NodeId, RequestId, Runtime, VolumeId, WorkloadId, WorkspaceId,
};

/// Idempotent named-volume provisioning request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Owning enrolled worker. Omission selects controller-local storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,
    /// Retained identity across response loss.
    pub request_id: RequestId,
    /// Explicit allocation settings.
    pub spec: VolumeSpec,
}

/// Idempotent deletion, separate from application lifecycle requests.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Stable identity across deletion retries.
    pub request_id: RequestId,
}

/// Operator-visible retained references; no host backing paths are exposed.
#[derive(Debug, Serialize, Deserialize)]
pub struct Inspection {
    /// Durable allocation and lifecycle.
    pub volume: Volume,
    /// Observed process receipt; attachment still requires acquiring disk locks.
    pub ownership: Ownership,
    /// Retained instances, including stopped and deleting instances.
    pub instances: Vec<InstanceId>,
    /// Pending image-acquisition requests that have pinned this volume.
    pub runs: Vec<RequestId>,
    /// Declarative revisions that pin this disk, even before acquisition admission.
    #[serde(default)]
    pub workloads: Vec<WorkloadId>,
    /// Shared workspaces that independently retain this backing disk.
    pub workspaces: Vec<WorkspaceId>,
}

/// Current disk-owner observation, independent of allocation lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Ownership {
    /// No current disk-lease observation is available from the owning worker.
    RemoteUnknown {
        /// Storage remains pinned to this enrolled node.
        worker: NodeId,
    },
    /// No surviving child or unresolved launch is recorded.
    Available,
    /// An independent worker has claimed the disk before spawning its child.
    Reserved {
        /// Provisioning or application attempt holding the claim.
        attempt: AttemptId,
    },
    /// A live parent is recording a child-creation result.
    Starting {
        /// Attempt that authorized process creation.
        attempt: AttemptId,
    },
    /// The actual formatter or VMM process is still alive.
    Running {
        /// Attempt whose child owns the disk.
        attempt: AttemptId,
    },
    /// A parent died during spawn; a host reboot is required to prove quiescence.
    Uncertain {
        /// Attempt whose unobserved child keeps the disk fenced.
        attempt: AttemptId,
    },
    /// Permanent tombstone prevents any subsequent attachment.
    Removed,
}

/// Concurrent provisioning jobs, including unfinished failed or deleting jobs.
pub(crate) const MAX_PROVISIONING_JOBS: usize = 2;
/// Minimum managed ext4 filesystem allocation.
pub const MIN_SIZE_MIB: u64 = 32;
/// Maximum explicitly allocated local volume, one TiB.
pub const MAX_SIZE_MIB: u64 = 1024 * 1024;

/// Original user selection, before resolving a mutable volume name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MountRequest {
    /// A volume name or immutable ID. Host paths are never accepted.
    pub volume: String,
    /// Absolute directory in the guest application filesystem.
    pub target: String,
    /// Still takes exclusive attachment ownership.
    #[serde(default)]
    pub read_only: bool,
}

/// A volume selection pinned before image acquisition and instance creation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    /// Immutable local volume identity.
    pub volume: VolumeId,
    /// Absolute application directory, fixed before boot.
    pub target: String,
    /// Read-only access in both Firecracker and the guest.
    pub read_only: bool,
}

/// Fixed capacity and initial filesystem ownership, independent of any instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeSpec {
    /// Operator name, unique until removal completes.
    pub name: String,
    /// Preallocated disk capacity in MiB.
    pub size_mib: u64,
    /// Numeric guest UID owning the initially empty filesystem root.
    pub uid: u32,
    /// Numeric guest GID owning that root.
    pub gid: u32,
    /// Initial filesystem features. Quota storage remains exclusively attached.
    #[serde(default)]
    pub filesystem: Filesystem,
    /// The runtime whose instances mount the volume: an ext4 disk for
    /// Firecracker, a Docker named volume for Docker.
    #[serde(default)]
    pub runtime: Runtime,
}

/// Filesystem features fixed when the initially empty disk is formatted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Filesystem {
    /// Ordinary ext4 with caller-selected initial ownership.
    #[default]
    Ext4,
    /// Ext4 user quotas with ten percent reserved for root-owned control metadata.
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

/// Durable volume lifecycle, separate from its attachment owner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum VolumeState {
    /// Provisioning is accepted; the disk is not yet available for attachment.
    Creating,
    /// Formatting and publication completed and their worker terminated.
    Ready,
    /// Provisioning failed. Removal still confirms formatter termination.
    Failed {
        /// Bounded operator diagnostic.
        reason: String,
    },
    /// Explicit deletion was accepted after checking all retained references.
    Deleting,
    /// Owned files are gone; request and name-reuse protection remain durable.
    Removed,
}

/// Durable named disk record. Process and mount ownership use disk leases.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Volume {
    /// Owning enrolled worker; absent means the controller's local worker.
    /// Storage never changes nodes through placement or name reuse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,
    /// Storage identity, independent of application instances.
    pub id: VolumeId,
    /// Original provisioning request.
    pub request_id: RequestId,
    /// Stable provisioning attempt, not a user-visible application instance.
    pub attempt: AttemptId,
    /// Immutable allocation settings.
    pub spec: VolumeSpec,
    /// Last authoritative provisioning or deletion observation.
    pub state: VolumeState,
}

impl VolumeSpec {
    /// Validate allocation limits and numeric ownership before side effects.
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

/// Validate a volume name or immutable UUID selector.
pub fn validate_selector(target: &str) -> io::Result<()> {
    if target.parse::<VolumeId>().is_err() {
        validate_name(target)?;
    }
    Ok(())
}

/// Validate the name namespace separately from immutable UUID selectors.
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
    /// Validate names, targets, and duplicate disk selections before resolution.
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

/// Parse an explicit binary capacity; bare numbers and rounding are rejected.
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
    fn mount_boundary_rejects_host_paths_sharing_duplicates_and_escaping_targets() -> io::Result<()>
    {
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
    fn capacity_parser_rejects_ambiguous_overflowing_or_out_of_range_sizes() -> io::Result<()> {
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
