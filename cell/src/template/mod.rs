pub(crate) mod controller;
pub(crate) mod files;

pub(crate) use controller::Controller;

use serde::{Deserialize, Serialize};

use crate::{
    checkpoint::Artifact,
    domain::{
        AttemptId, InstanceId, InstanceSpec, PoolId, RequestId, RevisionId, RunSpec, TemplateId,
        WorkloadId,
    },
    error::{Error, Result},
    image::PreparedImage,
};

pub const STORAGE_BUDGET: u64 = 8 * 1024 * 1024 * 1024;

pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;

pub const MAX_TEMPLATES: usize = 64;

pub const MAX_REQUESTS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    pub argv: Vec<String>,

    pub process: cell_protocol::ProcessSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,

    pub id: TemplateId,

    pub image: String,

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

impl State {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Ready => "ready",
            Self::Failed { .. } => "failed",
            Self::Deleting => "deleting",
            Self::Deleted => "deleted",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    pub id: TemplateId,

    pub name: Option<String>,

    pub request_id: RequestId,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub image: String,

    pub writable_mib: u32,

    pub defaults: Defaults,

    pub reserved_bytes: u64,

    pub state: State,

    pub manifest: Option<Manifest>,

    pub blocked: Option<String>,

    pub deletion_request: Option<RequestId>,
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

impl Template {
    pub(crate) fn resolve(&self, input: &RunSpec, image: &PreparedImage) -> Result<InstanceSpec> {
        if input.launch.resources.writable_mib != self.writable_mib {
            return Err(Error::invalid(format!(
                "template private disk requires --writable-mib {}; resizing is unsupported",
                self.writable_mib
            )));
        }

        let defaults = cell_protocol::image::ImageDefaults {
            entrypoint: Vec::new(),
            command: self.defaults.argv.clone(),
            environment: image.env.clone(),
            working_directory: self.defaults.process.working_directory.clone(),
            user: self.defaults.process.user.clone(),
            stop_signal: self.defaults.process.stop_signal.number().to_string(),
        };
        Ok(crate::image::resolve_run(input, &self.image, &defaults)?)
    }
}

pub(crate) fn validate_source(spec: &InstanceSpec) -> Result<()> {
    if !spec.mounts.is_empty()
        || !spec.workspaces.is_empty()
        || spec.private_network.is_some()
        || !spec.secret_environment.is_empty()
        || !spec.restart.is_never()
        || spec.auto_remove
    {
        return Err(Error::invalid(
            "template capture requires a local standalone sandbox without managed secrets, external storage, private-network membership, automatic restart, or automatic removal",
        ));
    }
    Ok(())
}
