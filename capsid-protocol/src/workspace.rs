use capsid_core::{
    Category, named_enum, range,
    units::{KIB, MIB, bytes_usize},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AttemptId, Error, InstanceId, Result, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
};

pub const MAX_MOUNTS: usize = 64;

pub const MAX_WORKSPACES: usize = 512;

pub const MAX_SESSIONS: usize = 128;

pub const MAX_NEW_GRANTS: usize = 4096;

pub const MAX_GRANTS: usize = 2 * MAX_NEW_GRANTS;

pub const GUEST_ROOT: &str = "/workspaces";

pub const MIN_STORAGE_UID: u32 = 1_000_000;

const MAX_STORAGE_UID: u32 = i32::MAX.unsigned_abs();

const QUOTA_BLOCK_BYTES: u64 = 4 * KIB;

const MIN_QUOTA_BYTES: u64 = 64 * KIB;

const MAX_QUOTA_BYTES: u64 = 256 * MIB;

const MIN_QUOTA_INODES: u64 = 16;

const MAX_QUOTA_INODES: u64 = 65_536;

const MAX_TARGET_BYTES: usize = bytes_usize(KIB);

const MAX_TARGET_COMPONENTS: usize = 8;

const MAX_COMPONENT_BYTES: usize = 128;

pub fn is_storage_uid(uid: u32) -> bool {
    (MIN_STORAGE_UID..=MAX_STORAGE_UID).contains(&uid)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RequiredMount {
    pub attachment: WorkspaceAttachmentId,

    pub target: String,

    pub access: Access,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "GuestWorkspaceMount"))]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub attachment: WorkspaceAttachmentId,

    pub grant: WorkspaceGrantId,

    pub generation: u64,

    pub target: String,

    pub access: Access,

    pub user: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClientRequest {
    pub version: u32,

    pub attachment: WorkspaceAttachmentId,

    pub grant: WorkspaceGrantId,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum MountState {
        Mounting = "mounting",
        Mounted = "mounted",
        Busy = "busy",
        Detaching = "detaching",
        Failed = "failed",
        Detached = "detached",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MountStatus {
    pub binding: Mount,

    pub state: MountState,

    pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GrantSpec {
    pub workspace: WorkspaceId,

    pub attachment: WorkspaceAttachmentId,

    pub id: WorkspaceGrantId,

    pub generation: u64,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub storage_attempt: AttemptId,

    pub access: Access,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StorageAction {
    Hello,

    Create {
        workspace: WorkspaceId,

        uid: u32,

        quota: Quota,
    },

    Inspect {
        workspace: WorkspaceId,
    },

    Delete {
        workspace: WorkspaceId,

        uid: u32,

        quota: Quota,
    },

    Grant {
        grant: GrantSpec,
    },

    Revoke {
        grant: GrantSpec,
    },

    GrantStatus {
        grant: WorkspaceGrantId,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StorageRequest {
    pub version: u32,

    pub storage_attempt: AttemptId,

    pub action: StorageAction,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StorageState {
        Creating = "creating",
        Ready = "ready",
        Deleting = "deleting",
        Removed = "removed",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StorageGrantState {
        Active = "active",
        Revoking = "revoking",
        Revoked = "revoked",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GrantStatus {
    pub spec: GrantSpec,

    pub state: StorageGrantState,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StorageResult {
    Hello {
        boot: Uuid,

        capacity_bytes: u64,
    },

    Workspace {
        workspace: WorkspaceId,

        uid: u32,

        quota: Quota,

        state: StorageState,

        bytes: u64,

        inodes: u64,
    },

    Grant {
        grant: GrantStatus,
    },

    Error {
        category: Category,

        message: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StorageResponse {
    pub version: u32,

    pub storage_attempt: AttemptId,

    pub result: StorageResult,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DataRequest {
    pub version: u32,

    pub storage_attempt: AttemptId,

    pub grant: WorkspaceGrantId,

    pub attempt: AttemptId,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DataResponse {
    Connected { grant: WorkspaceGrantId },

    Error { message: String },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "WorkspaceAccess"))]
    pub enum Access {
        ReadOnly = "read_only",
        ReadWrite = "read_write",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Quota {
    pub bytes: u64,

    pub inodes: u64,
}

impl Quota {
    pub fn validate(&self) -> Result<()> {
        range::check("bytes", self.bytes, MIN_QUOTA_BYTES..=MAX_QUOTA_BYTES)?;
        range::check("inodes", self.inodes, MIN_QUOTA_INODES..=MAX_QUOTA_INODES)?;
        if !self.bytes.is_multiple_of(QUOTA_BLOCK_BYTES) {
            return Err(Error::invalid(format!(
                "a workspace's bytes are a multiple of {QUOTA_BLOCK_BYTES}"
            )));
        }
        Ok(())
    }
}

pub fn validate_target(target: &str) -> Result<()> {
    let valid = target_path(target).is_some_and(|tail| {
        !tail.is_empty()
            && tail.split('/').count() <= MAX_TARGET_COMPONENTS
            && tail.split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part != ".capsid"
                    && part.len() <= MAX_COMPONENT_BYTES
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
            })
    });
    if !valid || target.len() > MAX_TARGET_BYTES {
        return Err(Error::invalid(format!(
            "workspace target must be a normal path below {GUEST_ROOT} with at most {MAX_TARGET_COMPONENTS} components"
        )));
    }
    Ok(())
}

pub fn target_path(target: &str) -> Option<&str> {
    target
        .strip_prefix(GUEST_ROOT)
        .and_then(|tail| tail.strip_prefix('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path;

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
            "/workspaces/.capsid/a",
            "/dev/a",
            "/workspaces/a\n",
        ] {
            assert!(validate_target(target).is_err(), "{target:?}");
        }
        assert!(path::overlap("/workspaces/a", "/workspaces/a/result"));
        assert!(!path::overlap("/workspaces/a", "/workspaces/ab"));
    }
}
