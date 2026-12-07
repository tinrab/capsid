use capsid_protocol::{ContentDigest, ProcessSettings};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, DurableClassId, InstanceId, InstanceSpec, PoolId, ProjectId, RequestId, RevisionId,
    TemplateId, WorkloadId,
    access::Principal,
    checkpoint::Artifact,
    error::{Error, Result},
    is_default,
    project::Share,
};

pub const STORAGE_BUDGET: u64 = 8 * 1024 * 1024 * 1024;

pub const MAX_TEMPLATES: usize = 64;

pub const MAX_REQUESTS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    pub argv: Vec<String>,

    pub process: ProcessSettings,
}

// The template whose private disk an instance starts from, named with the
// digest of the manifest it was selected with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Disk {
    pub id: TemplateId,

    pub manifest: ContentDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,

    pub id: TemplateId,

    pub image: ContentDigest,

    pub private_disk: Artifact,

    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,

    Ready,

    Failed { reason: String },

    Deleting,

    Deleted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: TemplateId,

    pub project: ProjectId,

    pub name: Option<String>,

    pub request_id: RequestId,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub image: ContentDigest,

    pub writable_mib: u32,

    pub defaults: Defaults,

    pub reserved_bytes: u64,

    pub state: State,

    pub manifest: Option<Manifest>,

    pub blocked: Option<String>,

    pub deletion_request: Option<RequestId>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub share: Share,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub instance: String,

    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    #[serde(flatten)]
    pub record: Template,

    pub consumers: Vec<RequestId>,

    pub workload_consumers: Vec<WorkloadId>,

    pub pool_consumers: Vec<PoolId>,

    pub durable_consumers: Vec<DurableClassId>,

    pub revision_consumers: Vec<RevisionConsumer>,

    pub catalogue_reserved_bytes: u64,

    pub storage_budget: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevisionConsumer {
    pub workload: WorkloadId,

    pub revision: RevisionId,

    pub instances: Vec<InstanceId>,
}

pub fn validate_source(spec: &InstanceSpec) -> Result<()> {
    if !spec.mounts.is_empty()
        || !spec.workspaces.is_empty()
        || spec.private_network.is_some()
        // A template's memory would carry the values to every project it is
        // shared with.
        || !spec.secrets.is_empty()
        || !spec.restart.is_never()
        || spec.auto_remove
    {
        return Err(Error::invalid(
            "template capture requires a standalone sandbox without managed secrets, external storage, private-network membership, automatic restart, or automatic removal",
        ));
    }
    Ok(())
}
