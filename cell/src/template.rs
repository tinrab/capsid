//! Immutable filesystem templates for fresh local sandbox boots.

use std::io;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    checkpoint::Artifact,
    domain::{AttemptId, InstanceId, InstanceSpec, RequestId, RunSpec},
};

#[cfg(target_os = "linux")]
pub(crate) mod files;
#[cfg(target_os = "linux")]
pub(crate) mod runtime;

/// Filesystem template format and management API capability.
pub const VERSION: u32 = 1;
/// Aggregate logical reservation, including capture staging and pinned dependencies.
pub const STORAGE_BUDGET: u64 = 8 * 1024 * 1024 * 1024;
/// Host storage that template operations must leave free.
pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;
/// Maximum live catalogue entries. Receipts separately bound retained tombstones.
pub const MAX_TEMPLATES: usize = 64;
/// Maximum accepted template mutations, preserving old receipts at the bound.
pub const MAX_REQUESTS: usize = 4096;

/// Process defaults deliberately retained without source environment overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    /// Configured application command, used unless a clone overrides it.
    pub argv: Vec<String>,
    /// Image-local process settings; readiness must be chosen for the new run.
    pub process: cell_protocol::ProcessSettings,
}

/// Pinned filesystem layout and boot artifacts for an independent cold boot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Explicit filesystem-template format.
    pub version: u32,
    /// Immutable template identity.
    pub id: Uuid,
    /// Prepared image content identity, never an image alias.
    pub image: String,
    /// Opaque private ext4 backing, preserving the upper and work directories.
    pub private_disk: Artifact,
    /// Exact immutable kernel required by the pinned image.
    pub kernel: Artifact,
    /// Exact immutable guest runtime required by the pinned image.
    pub runtime: Artifact,
    /// Exact immutable application filesystem below the private overlay.
    pub application: Artifact,
}

/// Durable publication and deletion state. Uncertainty retains artifact ownership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    /// Capture owns the stopped source until publication or confirmed failure.
    Creating,
    /// Complete verified artifacts may admit new consumers.
    Ready,
    /// Capture ended without publishing a usable template.
    Failed {
        /// Bounded diagnostic without environment values or file contents.
        reason: String,
    },
    /// New consumers are blocked; accepted references still pin the template.
    Deleting,
    /// Artifact collection completed; identity remains as a receipt tombstone.
    Deleted,
}

/// One immutable selection and its retained catalogue lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    /// Immutable identity, independent of optional name reuse.
    pub id: Uuid,
    /// Optional local selection name.
    pub name: Option<String>,
    /// Operator request that accepted capture.
    pub request_id: RequestId,
    /// Source sandbox, retained as provenance after source removal.
    pub instance: InstanceId,
    /// Exact stopped attempt accepted for capture.
    pub source_attempt: AttemptId,
    /// Pinned prepared image, also retained during incomplete capture.
    pub image: String,
    /// Captured private disk capacity, fixed for the first clone implementation.
    pub writable_mib: u32,
    /// Explicit safe process defaults, excluding source runtime credentials.
    pub defaults: Defaults,
    /// Conservative logical reservation including staging and boot dependencies.
    pub reserved_bytes: u64,
    /// Current lifecycle.
    pub state: State,
    /// Complete manifest after durable publication.
    pub manifest: Option<Manifest>,
    /// Current resource or ownership wait, without losing accepted capture intent.
    pub blocked: Option<String>,
    /// Accepted deletion identity, retained for recovery and explicit retries.
    pub deletion_request: Option<RequestId>,
}

/// Idempotent request to seal an explicitly stopped standalone sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Stable capture identity supplied by the caller.
    pub request_id: RequestId,
    /// Source name or immutable instance identity.
    pub instance: String,
    /// Optional local template name.
    pub name: Option<String>,
}

/// Idempotent explicit template deletion.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Stable deletion identity supplied by the caller.
    pub request_id: RequestId,
}

/// Template state with concrete references that currently prevent collection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Retained template metadata.
    #[serde(flatten)]
    pub record: Record,
    /// Pending run or retained-instance creation request identities.
    pub consumers: Vec<RequestId>,
    /// Accepted workloads, including queued jobs and services with retained revisions.
    pub workload_consumers: Vec<crate::domain::WorkloadId>,
    /// Pools retain their source even when every member is leased or removed.
    pub pool_consumers: Vec<Uuid>,
    /// Retained revisions and their instances that prevent template collection.
    pub revision_consumers: Vec<RevisionConsumer>,
    /// Aggregate reserved logical bytes for the local catalogue.
    pub catalogue_reserved_bytes: u64,
    /// Explicit logical storage limit.
    pub storage_budget: u64,
}

/// One revision retains its source until workload removal and instance cleanup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevisionConsumer {
    /// Workload that owns the revision, including its rollback history.
    pub workload: crate::domain::WorkloadId,
    /// Immutable revision that selected this filesystem template.
    pub revision: crate::domain::RevisionId,
    /// Instances whose cleanup still retains the revision's source.
    pub instances: Vec<InstanceId>,
}

impl Record {
    pub(crate) fn resolve(
        &self,
        input: &RunSpec,
        image: &crate::image::PreparedImage,
    ) -> io::Result<InstanceSpec> {
        if input.resources.writable_mib != self.writable_mib {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "template private disk requires --writable-mib {}; resizing is unsupported",
                    self.writable_mib
                ),
            ));
        }
        let defaults = cell_image::ImageDefaults {
            entrypoint: Vec::new(),
            command: self.defaults.argv.clone(),
            environment: image.env.clone(),
            working_directory: self.defaults.process.working_directory.clone(),
            user: self.defaults.process.user.clone(),
            stop_signal: self.defaults.process.stop_signal.number().to_string(),
        };
        crate::image::resolve_run(input, &self.image, &defaults).map_err(io::Error::other)
    }
}

/// Reject source configurations that cannot be captured as a standalone private filesystem.
pub(crate) fn validate_source(spec: &InstanceSpec) -> io::Result<()> {
    if !spec.mounts.is_empty()
        || !spec.workspaces.is_empty()
        || spec.private_network.is_some()
        || !spec.secret_environment.is_empty()
        || !spec.restart.is_never()
        || spec.auto_remove
    {
        return Err(io::Error::other(
            "template capture requires a local standalone sandbox without managed secrets, external storage, private-network membership, automatic restart, or automatic removal",
        ));
    }
    Ok(())
}
