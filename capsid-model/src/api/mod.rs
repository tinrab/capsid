pub mod route;

use std::borrow::Cow;

use capsid_core::{Category, encoding, is_default, len_u64};
use capsid_protocol::{ContentDigest, ExecOverrides, copy, forwarding, fs, session};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Error, Instance, InstanceSpec, NodeId, Operation, ProjectId, RequestId, Result,
    RunSpec, Runtime, RuntimeMode, SECRET_NAME, SecretReference, Selector, TransferId, Validate,
    bundle, execution, function, job::group, pool, time::UnixMillis, workload,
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

// The registry logins a project keeps.
pub const MAX_REGISTRY_LOGINS: u64 = 64;

const MAX_REGISTRY_USERNAME: usize = 256;

pub const FILES_PROTOCOL: &str = "capsid-files-v1";

pub const EXEC_PROTOCOL: &str = "capsid-exec-v1";

pub const TCP_PROTOCOL: &str = "capsid-tcp-v1";

pub const PEER_DATA_PROTOCOL: &str = "capsid-peer-data-v1";

// How every failure reads, from the API, the CLI under `--json`, and the MCP
// server alike. Some carry more fields, such as a ledger's `next` and `epoch`
// on a refused write.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct FailureBody<'a> {
    pub failure: Category,

    pub reason: Cow<'a, str>,
}

// The shell convention for a timeout that timeout(1) and container runtimes
// use.
pub const EXIT_TIMED_OUT: u8 = 124;

// The status a failure of Capsid itself exits with, by category, so a program
// tells them apart without reading the reason: the CLI's, and a command's
// over the SSH gateway that never started. A bad command line is invalid
// input, which is clap's own 2.
pub fn exit_code(category: Category) -> u8 {
    match category {
        Category::Internal => 1,
        Category::InvalidInput => 2,
        Category::NotFound => 3,
        Category::Conflict => 4,
        Category::PreconditionFailed => 5,
        Category::Busy => 6,
        Category::QuotaExceeded => 7,
        Category::StorageFull => 8,
        Category::PermissionDenied => 9,
        Category::Unauthenticated => 10,
        Category::Unsupported => 11,
        Category::TimedOut => EXIT_TIMED_OUT,
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: InstanceSpec,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    pub request_id: RequestId,

    pub run: RunSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Creation {
    pub instance: Instance,

    pub operation: Operation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InstanceRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CopyRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub action: copy::Action,
}

// One operation on the files of a running sandbox. Each is safe to send again:
// a write lands the same bytes at the same offset, and `parents` and
// `missing_ok` accept a directory that is there or a path that is gone.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub operation: FsOperation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum FsOperation {
    Stat {
        path: String,

        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        follow: bool,
    },

    List {
        path: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<String>,
    },

    Read {
        path: String,

        offset: u64,

        length: u64,
    },

    Write {
        path: String,

        offset: u64,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        data: Vec<u8>,

        create: bool,

        truncate: bool,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,
    },

    Set {
        path: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        times: Option<fs::Times>,
    },

    Mkdir {
        path: String,

        parents: bool,
    },

    Remove {
        path: String,

        recursive: bool,

        missing_ok: bool,
    },

    Rename {
        from: String,

        to: String,
    },
}

impl FsOperation {
    // The guest's form of the operation, and the bytes that follow it.
    pub fn into_guest(self) -> (fs::Operation, Vec<u8>) {
        match self {
            Self::Stat { path, follow } => (fs::Operation::Stat { path, follow }, Vec::new()),
            Self::List { path, after } => (fs::Operation::List { path, after }, Vec::new()),
            Self::Read {
                path,
                offset,
                length,
            } => (
                fs::Operation::Read {
                    path,
                    offset,
                    length,
                },
                Vec::new(),
            ),
            Self::Write {
                path,
                offset,
                data,
                create,
                truncate,
                mode,
            } => (
                fs::Operation::Write {
                    path,
                    offset,
                    length: len_u64(data.len()),
                    create,
                    truncate,
                    mode,
                },
                data,
            ),
            Self::Set {
                path,
                mode,
                size,
                times,
            } => (
                fs::Operation::Set {
                    path,
                    mode,
                    size,
                    times,
                },
                Vec::new(),
            ),
            Self::Mkdir { path, parents } => (fs::Operation::Mkdir { path, parents }, Vec::new()),
            Self::Remove {
                path,
                recursive,
                missing_ok,
            } => (
                fs::Operation::Remove {
                    path,
                    recursive,
                    missing_ok,
                },
                Vec::new(),
            ),
            Self::Rename { from, to } => (fs::Operation::Rename { from, to }, Vec::new()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FsReply {
    Stat {
        entry: fs::Entry,
    },

    // `next` is the name to pass as `after` for the next page, if any.
    Listed {
        entries: Vec<fs::Entry>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        next: Option<String>,
    },

    // `end` says the file ends with `data`.
    Read {
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        data: Vec<u8>,

        end: bool,
    },

    Done,
}

// Commits a running sandbox's changes as an image under `name`; the reply is
// the preparation that builds it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CommitRequest {
    pub request_id: RequestId,

    pub name: String,

    // The runtime to prepare the image for; the sandbox's own by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<Runtime>,

    // The image runs what its base runs, rather than the sandbox's command,
    // working directory, and user.
    #[serde(default, skip_serializing_if = "is_default")]
    pub base_process: bool,
}

// Adds one layer to an image the project sees, with store paths unpacked
// under /nix/store from the compressed NARs of a dataset's version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NixLayerRequest {
    pub request_id: RequestId,

    pub base: String,

    pub name: String,

    pub runtime: Runtime,

    pub dataset: Selector,

    // The version that holds every path's archive.
    pub manifest: ContentDigest,

    pub paths: Vec<NixPath>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NixPath {
    // A full store path, such as /nix/store/HASH-NAME.
    pub path: String,

    // The compressed archive's file in the version.
    pub file: ContentDigest,

    pub compression: String,

    pub nar_hash: ContentDigest,

    pub nar_size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SecretMetadata {
    pub project: ProjectId,

    pub name: String,

    pub reference: SecretReference,

    // The projects below bind it by name when they have no secret of their own
    // by that name.
    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SecretShareRequest {
    pub shared: bool,
}

// Flattened, so it cannot deny unknown fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Dependents {
    pub kind: String,

    pub names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RegistryLogin {
    pub registry: String,

    pub username: String,

    pub secret: String,
}

impl Validate for RegistryLogin {
    fn validate(&self) -> Result<()> {
        if self.username.is_empty()
            || self.username.len() > MAX_REGISTRY_USERNAME
            || self.username.contains([':', '\0', '\n'])
        {
            return Err(Error::invalid("invalid registry username"));
        }
        SECRET_NAME.validate(&self.secret)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RegistryLogoutRequest {
    pub registry: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RegistryLogout {
    pub removed: bool,
}

// What a daemon has of an uploaded artifact, and until when the transfer
// keeps it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ArtifactReceipt {
    pub artifact: ContentDigest,

    pub transfer: TransferId,

    pub expires_at: UnixMillis,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Revocation {
    pub revoked: NodeId,
}

// The SSH gateway's host key, in OpenSSH's `ssh-ed25519 KEY` form.
#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SshHostKey {
    pub public_key: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClaimRelease {
    pub expected_attempt: AttemptId,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn test_each_category_exits_with_its_own_code() {
        let codes: BTreeSet<u8> = Category::ALL
            .iter()
            .map(|category| exit_code(*category))
            .collect();
        assert_eq!(codes.len(), Category::ALL.len());
        assert!(!codes.contains(&0));
        assert_eq!(exit_code(Category::TimedOut), EXIT_TIMED_OUT);
        assert_eq!(exit_code(Category::InvalidInput), 2);
    }
}
