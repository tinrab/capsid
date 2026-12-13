pub mod route;

use std::borrow::Cow;

use capsid_core::Category;
use capsid_protocol::{ExecOverrides, copy, forwarding, session};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Error, Instance, InstanceSpec, NodeId, Operation, ProjectId, RequestId, Result,
    RunSpec, Runtime, RuntimeMode, SecretReference, bundle, execution, function, job::group, pool,
    project::Share, workload,
};

pub const VERSION: u32 = 1;

pub const VERSION_HEADER: &str = "x-capsid-api";

// Selects the project a request acts in, by name or ID; `*` selects every project.
pub const PROJECT_HEADER: &str = "x-capsid-project";

pub const ALL_PROJECTS: &str = "*";

pub const NOT_LEADER: &str = "this controller is not the leader; retry against the leader";

pub const DELEGATION_HEADER: &str = "x-capsid-attachment-route";

pub const FOLLOWER_HEADER: &str = "x-capsid-follower";

// The node of the leader a follower knows, which clients holding API
// endpoints by node move to.
pub const LEADER_NODE_HEADER: &str = "x-capsid-leader-node";

// On part of a list: the `after` that reads on from it.
pub const NEXT_HEADER: &str = "x-capsid-next";

pub const TRANSFER_HEADER: &str = "x-capsid-transfer";

// The SHA-256 of an exported image archive, which the client checks.
pub const ARCHIVE_DIGEST_HEADER: &str = "x-capsid-archive-digest";

pub const SECRET_REQUEST_HEADER: &str = "x-capsid-secret-request";

pub const SECRET_EXPECTED_HEADER: &str = "x-capsid-secret-expected";

// Egress credential replies name their byte format, which a reader must know.
pub const CREDENTIAL_VERSION_HEADER: &str = "x-capsid-credential-version";

pub const CREDENTIAL_VERSION: &str = "1";

// A credential goes into an HTTP header value, so it is visible ASCII without spaces.
pub fn valid_credential(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.iter().all(|byte| (33..=126).contains(byte))
}

pub const FILES_PROTOCOL: &str = "capsid-files-v1";

pub const EXEC_PROTOCOL: &str = "capsid-exec-v1";

pub const TCP_PROTOCOL: &str = "capsid-tcp-v1";

pub const PEER_DATA_PROTOCOL: &str = "capsid-peer-data-v1";

// Some errors carry more fields, such as a ledger's `next` and `epoch` on a
// refused write.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody<'a> {
    pub error: Cow<'a, str>,

    pub category: Category,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: InstanceSpec,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    pub request_id: RequestId,

    pub run: RunSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Creation {
    pub instance: Instance,

    pub operation: Operation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub argv: Vec<String>,

    #[serde(default)]
    pub overrides: ExecOverrides,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<bundle::Mount>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecSessionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub argv: Vec<String>,

    #[serde(default)]
    pub overrides: ExecOverrides,

    pub options: session::Options,

    #[serde(default)]
    pub initial_size: Option<session::Size>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub action: copy::Action,
}

// Commits a running sandbox's changes as an image under `name`; the reply is
// the preparation that builds it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitRequest {
    pub request_id: RequestId,

    pub name: String,

    // The runtime to prepare the image for; the sandbox's own by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<Runtime>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretMetadata {
    pub project: ProjectId,

    pub name: String,

    pub reference: SecretReference,
}

// Flattened, so it cannot deny unknown fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretInspection {
    #[serde(flatten)]
    pub metadata: SecretMetadata,

    // What binds the secret, which keeps it from being removed.
    pub users: Vec<Dependents>,
}

// Up to ten records of one kind, such as instances or workloads, by name,
// that keep another record, such as a secret or a project, from being
// removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dependents {
    pub kind: String,

    pub names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryLogin {
    pub registry: String,

    pub username: String,

    pub secret: String,
}

impl RegistryLogin {
    const MAX_USERNAME: usize = 256;

    pub fn validate(&self) -> Result<()> {
        if self.username.is_empty()
            || self.username.len() > Self::MAX_USERNAME
            || self.username.contains([':', '\0', '\n'])
        {
            return Err(Error::invalid("invalid registry username"));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryLogoutRequest {
    pub registry: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RegistryLogout {
    pub removed: bool,
}

// Shares an image name of the selected project with the projects below it or
// with every project, or makes it private again.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShareRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    pub share: Share,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Revocation {
    pub revoked: NodeId,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimRelease {
    pub expected_attempt: AttemptId,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CacheUsage {
    pub limit_bytes: u64,

    pub used_bytes: u64,

    pub reserved_bytes: u64,

    pub leases: usize,

    pub objects: usize,

    pub reserved_objects: usize,

    // Boot snapshots are kept beside the cache, under their own budget.
    pub snapshots: usize,

    pub snapshot_bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AttachmentUsage {
    pub controller_streams: usize,

    pub delegated_streams: usize,

    pub pending: usize,

    pub active: usize,

    pub draining: usize,

    pub global_limit: usize,

    pub per_worker_limit: usize,

    pub workspace_data: usize,

    pub workspace_data_pending: usize,

    pub workspace_data_global_limit: usize,

    pub workspace_data_per_worker_limit: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Health {
    pub api_version: u32,

    pub mode: RuntimeMode,

    pub keyring_sealed: bool,

    #[serde(default)]
    pub remote_attachment_channels: Option<AttachmentUsage>,

    pub limits: Limits,
}

// The limits a client may want to know before it asks for more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    pub workloads: u64,

    pub replicas: u16,

    pub pool_members: u16,

    pub pool_wait_ms: u64,

    pub function_sandboxes: u16,

    pub unfinished_calls: u64,

    pub group_concurrency: u16,

    pub instances_per_worker: u64,

    pub published_ports: usize,

    pub connections_per_replica: usize,

    pub attempt_history: u64,
}

impl Limits {
    pub const CURRENT: Self = Self {
        workloads: workload::MAX_WORKLOADS,
        replicas: workload::MAX_REPLICAS,
        pool_members: pool::MAX_MEMBERS,
        pool_wait_ms: pool::MAX_WAIT_MS,
        function_sandboxes: function::MAX_SANDBOXES,
        unfinished_calls: function::MAX_UNFINISHED_CALLS,
        group_concurrency: group::MAX_CONCURRENCY,
        instances_per_worker: execution::ACTIVE_CAPACITY,
        published_ports: forwarding::MAX_PORTS,
        connections_per_replica: forwarding::MAX_CONNECTIONS,
        attempt_history: execution::HISTORY_CAPACITY,
    };
}
