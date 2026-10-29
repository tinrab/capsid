//! Shared workspace access, quota limits, and reserved guest mount targets.

use std::io;

use serde::{Deserialize, Serialize};

/// Maximum simultaneous logical mounts in one application guest.
pub const MAX_MOUNTS: usize = 64;
/// Optional dynamic guest mount capability, independent of storage control.
pub const MOUNT_VERSION: u32 = crate::VERSION;
/// Fixed guest-to-host connection for execution-scoped workspace data.
pub const CLIENT_PORT: u32 = 1032;
/// Storage control and data handshake version, independent of guest management.
pub const VERSION: u32 = crate::VERSION;
/// Host-only storage control port inside the storage guest.
pub const CONTROL_PORT: u32 = 1030;
/// Host-only SFTP session admission port inside the storage guest.
pub const DATA_PORT: u32 = 1031;
/// Bound on durable workspace identities, including deletion tombstones.
pub const MAX_WORKSPACES: usize = 512;
/// Bound on admitted session processes, across all workspaces.
pub const MAX_SESSIONS: usize = 128;
/// New grants stop before consuming space reserved for revocation tombstones.
pub const MAX_NEW_GRANTS: usize = 4096;
/// Total retained grants, including unknown-grant revocations.
pub const MAX_GRANTS: usize = 2 * MAX_NEW_GRANTS;

/// Logical mount that must be installed before this boot's application starts.
/// A replacement execution obtains a fresh grant for this stable attachment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequiredMount {
    /// Stable logical attachment, independent of its current grant generation.
    pub attachment: String,
    /// Exact guest target selected by the controller.
    pub target: String,
    /// Exact access mode required by the application.
    pub access: Access,
}

/// Immutable client mount intent. The host supplies authority out of band.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    /// Logical attachment identity.
    pub attachment: String,
    /// Unique storage grant identity; never reused after cleanup.
    pub grant: String,
    /// Logical attachment's monotonic execution generation.
    pub generation: u64,
    /// Validated path inside the reserved workspace tree.
    pub target: String,
    /// Client permission hint. Storage enforces the actual authority.
    pub access: Access,
    /// Immutable application user resolved inside the guest, used for UID mapping.
    pub user: String,
}

/// Client selects only an existing grant, never a destination or access role.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientRequest {
    /// Dynamic mount protocol version.
    pub version: u32,
    /// Logical attachment selected by the trusted guest runtime.
    pub attachment: String,
    /// Execution-scoped grant selected by the trusted guest runtime.
    pub grant: String,
}

/// Guest mount lifecycle, independent of storage authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MountState {
    /// The owned client is starting; its filesystem is not installed yet.
    Mounting,
    /// The owned FUSE filesystem is installed at its pinned target.
    Mounted,
    /// Open handles prevent ordinary unmount.
    Busy,
    /// Unmount is accepted but an owned process has not yet terminated.
    Detaching,
    /// Client failure leaves the installed mount in place until cleanup.
    Failed,
    /// The mount and its owned processes are gone; replay cannot recreate it.
    Detached,
}

/// One bounded observation, scoped to the immutable mount intent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MountStatus {
    /// Original identity and target.
    pub binding: Mount,
    /// Current guest observation; never proof of server fencing.
    pub state: MountState,
    /// Bounded diagnostic for failed or busy operations.
    pub message: Option<String>,
}

/// Immutable authority of one execution-scoped grant, installed by the host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantSpec {
    /// Workspace identity, never a filesystem path.
    pub workspace: String,
    /// Logical attachment identity.
    pub attachment: String,
    /// Unique grant identity, never reused after revocation.
    pub id: String,
    /// Logical attachment's monotonic execution generation.
    pub generation: u64,
    /// Target instance identity.
    pub instance: String,
    /// Target guest boot identity.
    pub attempt: String,
    /// Storage guest boot that originally issued this grant.
    pub storage_attempt: String,
    /// Server-side authority, independent of client mount flags.
    pub access: Access,
}

/// Storage operations available only through the host control channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StorageAction {
    /// Discover the current boot and storage limits without a side effect.
    Hello,
    /// Materialize one immutable quota identity and directory.
    Create {
        /// Immutable workspace identity.
        workspace: String,
        /// Unique unprivileged UID allocated by the controller.
        uid: u32,
        /// Hard storage limits.
        quota: Quota,
    },
    /// Read durable workspace state and quota usage.
    Inspect {
        /// Immutable workspace identity.
        workspace: String,
    },
    /// Delete only after every storage grant has been revoked.
    Delete {
        /// Immutable workspace identity.
        workspace: String,
        /// Original allocation, retained even if deletion precedes creation.
        uid: u32,
        /// Original limits, checked against any existing allocation.
        quota: Quota,
    },
    /// Admit a grant without starting a session process.
    Grant {
        /// Immutable authority and execution scope.
        grant: GrantSpec,
    },
    /// Reject future sessions and confirm all old session processes have ended.
    Revoke {
        /// Full identity also permits safe revocation before delayed grant creation.
        grant: GrantSpec,
    },
    /// Read one grant's current state, including retained revocation.
    GrantStatus {
        /// Immutable grant identity.
        grant: String,
    },
}

/// One bounded control exchange scoped to the current storage guest boot.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageRequest {
    /// Storage protocol version.
    pub version: u32,
    /// Reject a route to a replacement storage execution.
    pub storage_attempt: String,
    /// Operation to reconcile or inspect.
    pub action: StorageAction,
}

/// Durable materialization state in the storage service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageState {
    /// Intent is durable but materialization is incomplete.
    Creating,
    /// Directory and quota are durable.
    Ready,
    /// Deletion intent is durable and cannot be reversed by a create replay.
    Deleting,
    /// Files are gone; identity remains protected against resurrection.
    Removed,
}

/// Storage-side grant state. Revoking still reserves the writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageGrantState {
    /// Sessions may be admitted under the immutable authority.
    Active,
    /// Admission is closed; old processes may still be terminating.
    Revoking,
    /// Admission is closed and every session process has ended.
    Revoked,
}

/// Authoritative storage-side grant observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantStatus {
    /// Original authority, including the boot that issued it.
    pub spec: GrantSpec,
    /// Revocation is terminal for this grant identity.
    pub state: StorageGrantState,
}

/// Result of one control action. No backing path or session credential is exposed.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StorageResult {
    /// Current storage boot and bounded capacity.
    Hello {
        /// Kernel boot identity, independent of the service process.
        boot: String,
        /// Nominal capacity of the exclusively owned block device.
        capacity_bytes: u64,
    },
    /// Materialization or deletion observation.
    Workspace {
        /// Immutable identity.
        workspace: String,
        /// Storage-side UID.
        uid: u32,
        /// Immutable hard limits.
        quota: Quota,
        /// Durable lifecycle.
        state: StorageState,
        /// Kernel-accounted allocation, including directories.
        bytes: u64,
        /// Kernel-accounted inode use.
        inodes: u64,
    },
    /// A current grant receipt, not its original potentially stale response.
    Grant {
        /// Original identity and current authority.
        grant: GrantStatus,
    },
    /// Bounded operational error; no success is implied.
    Error {
        /// Diagnostic for inspection and retry.
        message: String,
    },
}

/// Control response scoped to the service that actually answered.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageResponse {
    /// Storage protocol version.
    pub version: u32,
    /// Current storage execution, even when returning an old grant's revocation.
    pub storage_attempt: String,
    /// Authoritative result.
    pub result: StorageResult,
}

/// Host-prepended SFTP admission header. Guest bytes begin after its response.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataRequest {
    /// Storage protocol version.
    pub version: u32,
    /// Current storage execution selected by the host.
    pub storage_attempt: String,
    /// Grant fixed by the authenticated worker route.
    pub grant: String,
    /// Guest execution fixed by the authenticated worker route.
    pub attempt: String,
}

/// Data admission result, sent before the SFTP subprocess can consume guest bytes.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DataResponse {
    /// One owned SFTP process was durably recorded and authorized to start.
    Connected {
        /// Accepted immutable grant identity.
        grant: String,
    },
    /// No SFTP process is authorized for this connection.
    Error {
        /// Bounded rejection reason.
        message: String,
    },
}

/// Permissions enforced by the storage service, independently of client flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    /// Read existing files without modifying storage.
    ReadOnly,
    /// The workspace's single admitted writer.
    ReadWrite,
}

/// Hard storage limits charged to one workspace's server-side identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quota {
    /// Maximum allocated data and directory bytes.
    pub bytes: u64,
    /// Maximum allocated inodes, including the workspace data directory.
    pub inodes: u64,
}

impl Quota {
    /// Reject unbounded, sub-block, and oversized local allocations.
    pub fn validate(self) -> io::Result<()> {
        if !(64 * 1024..=256 * 1024 * 1024).contains(&self.bytes)
            || !self.bytes.is_multiple_of(4096)
            || !(16..=65536).contains(&self.inodes)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "workspace quota requires 64 KiB to 256 MiB in whole 4 KiB blocks and 16 to 65536 inodes",
            ));
        }
        Ok(())
    }
}

/// Validate a logical target before descriptor-based resolution in the guest.
pub fn validate_target(target: &str) -> io::Result<()> {
    let valid = target.strip_prefix("/workspaces/").is_some_and(|tail| {
        !tail.is_empty()
            && tail.split('/').count() <= 8
            && tail.split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part != ".cell"
                    && part.len() <= 128
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
            })
    });
    if !valid || target.len() > 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "workspace target must be a normal path below /workspaces with at most eight components",
        ));
    }
    Ok(())
}

/// Whether either target hides the other, including an exact duplicate.
pub fn targets_overlap(left: &str, right: &str) -> bool {
    left == right
        || left
            .strip_prefix(right)
            .is_some_and(|suffix| suffix.starts_with('/'))
        || right
            .strip_prefix(left)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_targets_stay_below_the_reserved_directory() {
        for target in [
            "/workspaces/a",
            "/workspaces/a/results",
            "/workspaces/result-1",
        ] {
            assert!(validate_target(target).is_ok(), "{target}");
        }
        for target in [
            "/workspaces",
            "/workspaces/",
            "/workspaces//a",
            "/workspaces/a/../b",
            "/workspaces/./a",
            "/workspaces/.cell/a",
            "/dev/a",
            "/workspaces/a\n",
        ] {
            assert!(validate_target(target).is_err(), "{target:?}");
        }
        assert!(targets_overlap("/workspaces/a", "/workspaces/a/result"));
        assert!(!targets_overlap("/workspaces/a", "/workspaces/ab"));
    }
}
