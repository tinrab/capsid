use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    time::Duration,
};

use capsid_core::{
    is_default, len_u64, named_enum, range,
    units::{DAY_MS, MINUTE_MS, SECOND_MS},
};
use capsid_protocol::{ContentDigest, Probe};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::{
    CheckpointId, DURABLE_KEY, DurableClassId, DurableId, EgressPolicy, Instance, InstanceId,
    InstanceSpec, Launch, Name, NodeId, ProjectId, PullPolicy, RequestId, Resources, RunSpec,
    Runtime, SELECTOR, Standby, Validate, VolumeId, VolumeMountRequest,
    access::Principal,
    bundle,
    error::{Error, Result},
    metrics::Times,
    placement::Rules,
    private_network::{Endpoint, Fencing},
    time::UnixMillis,
    volume::Claim,
};

// The most classes the cluster holds across every project.
pub const MAX_CLASSES: u64 = 64;

// The most sandboxes, removed ones aside, that one class holds.
pub const MAX_DURABLES_PER_CLASS: u64 = 4096;

pub const DEFAULT_SHARDS: u16 = 64;

pub const MAX_SHARDS: u16 = 1024;

pub const DEFAULT_STORAGE_MIB: u32 = 1024;

pub const MAX_STORAGE_MIB: u32 = 10_240;

// A class name leaves room in an instance name for the key's hash.
const MAX_CLASS_NAME_LEN: usize = 50;

// Hex digits of the key's hash in the instance name.
const KEY_HASH_LEN: usize = 12;

const MAX_EXPORT_LEN: usize = 128;

const MIN_IDLE_MS: u64 = SECOND_MS;

const MAX_IDLE_MS: u64 = DAY_MS;

const MIN_READY_TIMEOUT_MS: u64 = 100;

pub const MAX_READY_TIMEOUT_MS: u64 = 600_000;

// How long an image class's sandbox stays up without a request.
const DEFAULT_SANDBOX_IDLE_MS: u64 = 5 * MINUTE_MS;

// How long a script class's object stays in memory without an event, as
// Cloudflare evicts an idle Durable Object.
pub const DEFAULT_OBJECT_IDLE_MS: u64 = 10 * SECOND_MS;

// How many requests wait for an object, or for a serial sandbox, before the
// next ones get a 503.
pub const MAX_WAITING: usize = 128;

// How long one run of an alarm may take, as Cloudflare allows an alarm
// handler.
pub const MAX_ALARM_MS: u64 = 15 * MINUTE_MS;

pub const MIN_ALARM_MS: u64 = SECOND_MS;

// The most WebSockets one script durable holds.
pub const MAX_OBJECT_SOCKETS: usize = 32_768;

// A worker that has not reached its controller for this long refuses the
// commits and reads of the shards it owns, so an owner cut off from the
// cluster stops writing before the controller moves its shards.
pub const OWNER_LEASE_MS: u64 = 10 * SECOND_MS;

// What the leader waits beyond a worker's lease before it moves the shards
// that the worker's hosts own: the time a heartbeat takes to arrive, and the
// difference between the two hosts' clocks.
pub const FAILOVER_MARGIN_MS: u64 = 10 * SECOND_MS;

// How many workers keep each shard's storage, when the cluster has that
// many; a commit is durable once a majority of them have it.
pub const SHARD_REPLICAS: usize = 3;

// The headers that send a request on a script host's control port to an
// object instead of a script.
pub const CLASS_HEADER: &str = "x-capsid-durable-class";

pub const KEY_HEADER: &str = "x-capsid-durable-key";

// A request with this header and a JSON array body calls the object's method
// of this name with those arguments.
pub const METHOD_HEADER: &str = "x-capsid-durable-method";

// A request with this header deletes the object's storage instead of
// reaching its code; only the API sets it, after the worker removed every
// durable header a caller sent.
pub const DELETE_HEADER: &str = "x-capsid-durable-delete";

// A request with this header asks the object's host what it knows of the
// object, without waking it; only the API sets it.
pub const INSPECT_HEADER: &str = "x-capsid-durable-inspect";

// What every header above starts with. Workers remove the ones a client sent
// and set their own, so a request reaches only the object they checked.
pub const HEADER_PREFIX: &str = "x-capsid-durable-";

// A script host marks the answers it gives itself instead of the object, such
// as a reset object or a shard it doesn't own, so that a caller tells them from
// the object's own responses.
pub const FAILURE_HEADER: &str = "x-capsid-durable-failure";

// How long a request waits for a shard that is moving, or has no owner yet,
// before it is refused.
pub const SHARD_WAIT: Duration = Duration::from_secs(10);

fn default_ready_timeout_ms() -> u64 {
    60_000
}

// What one durable may do at a time under its project's ceilings; the
// script host and the worker enforce them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub waiting: u64,

    pub alarm_ms: u64,

    pub sockets: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            waiting: len_u64(MAX_WAITING),
            alarm_ms: MAX_ALARM_MS,
            sockets: len_u64(MAX_OBJECT_SOCKETS),
        }
    }
}

// A class of durables, backed either by an image, whose sandboxes serve one
// key each, or by a class that a script exports, whose objects run in the
// project's script hosts. One flat file holds the fields of both backings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClassSpec {
    pub name: Name,

    // A prepared image; a class never pulls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,

    // The guest port that clients reach through `capsid durable forward` and
    // `fetch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<NonZeroU16>,

    // A script in the class's project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<Name>,

    // The class that the script's main module exports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<String>,

    // How many shards the keys of a class with storage spread over; fixed
    // once the class exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<u16>,

    // The most storage one durable may hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_mib: Option<u32>,

    // A sandbox takes one request at a time; its worker queues the rest.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub serial: bool,

    // A sandbox with no request for this long stops, and an object with no
    // event for this long leaves memory; see `idle_ms()` for the defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub idle: Idle,

    // How long a request waits for a sandbox to start and become ready.
    #[serde(default = "default_ready_timeout_ms")]
    pub ready_timeout_ms: u64,

    // Where its sandboxes may start. Each key gets a worker of its own, and
    // keeps it while its volume is there.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub placement: Rules,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub resources: Resources,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,

    // Code bundles mounted into each sandbox, as the Python SDK mounts an
    // app's code.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<bundle::Mount>,

    // The durable classes of the project whose keys its sandboxes may call.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub durables: BTreeSet<Name>,

    // The functions its sandboxes may call.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub functions: BTreeSet<Name>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Probe>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<Claim>,
}

// What runs a class's durables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backing<'a> {
    Image { image: &'a str, port: NonZeroU16 },

    Script { script: &'a Name, export: &'a str },
}

// What an idle sandbox does. A checkpointed one resumes with its memory on the
// next request; when a capture or a restore fails, it stops or boots instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Idle {
    #[default]
    Stop,

    Checkpoint,
}

impl Validate for ClassSpec {
    fn validate(&self) -> Result<()> {
        if self.name.as_str().len() > MAX_CLASS_NAME_LEN {
            return Err(Error::invalid(format!(
                "durable class names have at most {MAX_CLASS_NAME_LEN} characters"
            )));
        }

        range::check("idle_ms", self.idle_ms(), MIN_IDLE_MS..=MAX_IDLE_MS)?;
        range::check(
            "ready_timeout_ms",
            self.ready_timeout_ms,
            MIN_READY_TIMEOUT_MS..=MAX_READY_TIMEOUT_MS,
        )?;
        if let Some(storage_mib) = self.storage_mib {
            range::check("storage_mib", storage_mib, 1..=MAX_STORAGE_MIB)?;
        }

        match self.backing()? {
            Backing::Image { .. } => self.validate_image(),
            Backing::Script { export, .. } => self.validate_script(export),
        }
    }
}

impl ClassSpec {
    // What runs the class's durables; a spec names an image or a script,
    // never both.
    pub fn backing(&self) -> Result<Backing<'_>> {
        match (&self.image, &self.script) {
            (Some(image), None) => {
                let port = self
                    .port
                    .ok_or_else(|| Error::invalid("a durable class with an image names a port"))?;
                Ok(Backing::Image { image, port })
            }
            (None, Some(script)) => {
                let export = self.export.as_deref().ok_or_else(|| {
                    Error::invalid("a durable class with a script names the class it exports")
                })?;
                Ok(Backing::Script { script, export })
            }
            (Some(_), Some(_)) => Err(Error::invalid(
                "a durable class names an image or a script, not both",
            )),
            (None, None) => Err(Error::invalid("a durable class names an image or a script")),
        }
    }

    pub fn is_script(&self) -> bool {
        self.script.is_some()
    }

    pub fn idle_ms(&self) -> u64 {
        let default = if self.is_script() {
            DEFAULT_OBJECT_IDLE_MS
        } else {
            DEFAULT_SANDBOX_IDLE_MS
        };
        self.idle_ms.unwrap_or(default)
    }

    // The shards the keys of a class with storage spread over.
    pub fn shard_count(&self) -> u16 {
        self.shards.unwrap_or(DEFAULT_SHARDS)
    }

    // Whether the class keeps its durables' storage in shards: a script
    // class always, an image class when it has `storage_mib`.
    pub fn has_shards(&self) -> bool {
        self.storage_limit_mib().is_some()
    }

    // How the replicas of the class's shards fence writers: by the shard's
    // owner for a script class, by each key's sandbox for an image class.
    pub fn fencing(&self) -> Fencing {
        if self.is_script() {
            Fencing::Shard
        } else {
            Fencing::Key
        }
    }

    // The most storage one durable may hold: a script durable always has
    // storage, a sandbox only when its class asks for it.
    pub fn storage_limit_mib(&self) -> Option<u32> {
        if self.is_script() {
            Some(self.storage_mib.unwrap_or(DEFAULT_STORAGE_MIB))
        } else {
            self.storage_mib
        }
    }

    fn validate_image(&self) -> Result<()> {
        if self.export.is_some() {
            return Err(Error::invalid(
                "export belongs to a durable class with a script",
            ));
        }

        if self.shards.is_some() && self.storage_mib.is_none() {
            return Err(Error::invalid(
                "shards belongs to a durable class with storage_mib or a script",
            ));
        }

        range::check("shards", self.shard_count(), 1..=MAX_SHARDS)?;

        if self.idle == Idle::Checkpoint && self.runtime != Runtime::Firecracker {
            return Err(Error::unsupported(format!(
                "only the firecracker runtime keeps an idle sandbox's memory; with {}, use idle = \"stop\", which keeps its files",
                self.runtime
            )));
        }

        if let Some(volume) = &self.volume {
            volume.validate()?;
        }

        self.run(Name::create("probe")?, None)?.validate()
    }

    fn validate_script(&self, export: &str) -> Result<()> {
        for (field, set) in [
            ("port", self.port.is_some()),
            ("argv", !self.argv.is_empty()),
            ("environment", !self.environment.is_empty()),
            ("working_directory", self.working_directory.is_some()),
            ("bundles", !self.bundles.is_empty()),
            ("durables", !self.durables.is_empty()),
            ("functions", !self.functions.is_empty()),
            ("readiness", self.readiness.is_some()),
            ("resources", !is_default(&self.resources)),
            ("runtime", !is_default(&self.runtime)),
            ("egress", !is_default(&self.egress)),
            ("placement", !is_default(&self.placement)),
            ("volume", self.volume.is_some()),
            ("idle = \"checkpoint\"", self.idle != Idle::Stop),
            ("serial", self.serial),
        ] {
            if set {
                return Err(Error::invalid(format!(
                    "{field} belongs to a durable class with an image"
                )));
            }
        }

        range::check("shards", self.shard_count(), 1..=MAX_SHARDS)?;
        validate_export(export)
    }

    // The run of one sandbox of an image class, which mounts `volume` when
    // the class has one.
    pub fn run(&self, name: Name, volume: Option<VolumeId>) -> Result<RunSpec> {
        let Backing::Image { image, port } = self.backing()? else {
            return Err(Error::invalid(format!(
                "durable class {} is backed by a script and runs no sandboxes",
                self.name
            )));
        };
        let mounts = match (&self.volume, volume) {
            (Some(spec), Some(volume)) => vec![VolumeMountRequest {
                volume: volume.to_string(),
                target: spec.path.clone(),
                read_only: false,
            }],
            _ => Vec::new(),
        };
        Ok(RunSpec {
            name,
            auto_remove: false,
            sleep_after_ms: None,
            standby: Standby::None,
            standby_every_ms: None,
            launch: Launch {
                pull_policy: PullPolicy::Never,
                argv: self.argv.clone(),
                environment: self.environment.clone(),
                working_directory: self.working_directory.clone(),
                bundles: self.bundles.clone(),
                durables: self.durables.clone(),
                functions: self.functions.clone(),
                readiness: self.readiness.clone(),
                egress: self.egress,
                runtime: self.runtime,
                resources: self.resources.clone(),
                exposed_ports: vec![port],
                mounts,
                placement: self.placement.clone(),
                ..Launch::new(image.to_owned())
            },
        })
    }
}

// An exported class is named by a JavaScript identifier; the default export
// holds the script's handlers.
fn validate_export(export: &str) -> Result<()> {
    let mut bytes = export.bytes();
    let starts = bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || b"_$".contains(&byte));
    if !starts
        || export.len() > MAX_EXPORT_LEN
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || b"_$".contains(&byte))
    {
        return Err(Error::invalid(format!(
            "export {export:?} is not a JavaScript identifier"
        )));
    }

    if export == "default" {
        return Err(Error::invalid(
            "a durable class names an export other than the default one",
        ));
    }
    Ok(())
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum ClassState {
        Active = "active",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DurableClass {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: DurableClassId,

    pub project: ProjectId,

    pub request_id: RequestId,

    // Increases with each update that changes what the sandboxes run; a
    // sandbox on an older revision is replaced when it next starts.
    pub revision: u64,

    // The newest generation any key of the class reached. A key made again
    // after its removal starts past it, so that the replicas of a class
    // with storage, which fence each key by its generation, take its
    // sandbox's commits.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub last_generation: u64,

    pub spec: ClassSpec,

    // The manifest an image class's image was selected with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<ContentDigest>,

    // What an image class's sandboxes run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<InstanceSpec>,

    pub state: ClassState,

    pub created_at: UnixMillis,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum State {
        // Waiting for its volume, then its first run.
        Creating = "creating",
        Starting = "starting",
        Running = "running",
        Stopping = "stopping",
        Stopped = "stopped",
        Removing = "removing",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Durable {
    pub id: DurableId,

    pub class: DurableClassId,

    pub project: ProjectId,

    pub key: String,

    pub instance_name: Name,

    // The root of the request IDs the controller derives for this sandbox's
    // runs and operations.
    pub request_id: RequestId,

    // The class revision its current instance runs.
    pub revision: u64,

    // How many instances have served it; a replacement adds one.
    // A class with storage fences each key's commits by it.
    pub generation: u64,

    // Its first generation: storage of an older one belongs to a removed
    // key of the same name, and reads as nothing.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub since: u64,

    // How many times its instance has started again after a stop or a
    // crash; with the generation, it keys the request IDs of its operations.
    pub cycle: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<VolumeId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

    // Instances it left on a gone worker when it started on another; each
    // is removed once its worker reports it stopped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub abandoned: Vec<InstanceId>,

    // The idle checkpoint its instance resumes from, until it is restored or
    // discarded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CheckpointId>,

    // Why its last idle checkpoint or restore failed; it stopped or booted
    // instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_error: Option<String>,

    pub state: State,

    // Replace the instance at the next stop, whatever its revision.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub replace: bool,

    // The sandbox stays up until this time; its worker's reports of
    // requests move it later.
    pub active_until: UnixMillis,

    // What its database holds, as its worker last reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,

    // When the alarm its storage holds is due, as its worker last reported
    // it; a stopped sandbox starts for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,

    pub created_at: UnixMillis,
}

// One shard of a class with storage: the keys whose hash picks it, the
// workers that keep their storage, and, for a script class, the script host
// attempt that serves them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Shard {
    pub class: DurableClassId,

    pub index: u16,

    // Rises each time the shard gets a new owner or new replicas.
    pub generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Endpoint>,

    // The workers that keep the shard's storage, the owner's first; for an
    // image class, the first copies the shard to new replicas.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replicas: Vec<NodeId>,

    // The replicas before the last change of `replicas`, a majority of which
    // hold every acknowledged commit until the owner has claimed the shard
    // and copied it to `replicas`; empty once it has.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,

    // Why the shard stays where it is although its owner is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,

    pub moved_at: UnixMillis,

    // What its objects hold together, as the worker that keeps it last
    // reported.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub stored_bytes: u64,

    // The WebSockets open to its objects, as its owner last reported.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub sockets: u64,
}

named_enum! {
    // Why a shard got a new owner.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum MoveReason {
        // It had none.
        Assign = "assign",
        // Another host had at least two fewer shards.
        Rebalance = "rebalance",
        // The owner's worker was gone for its lease and the margin, or the
        // owner's attempt ended.
        Failover = "failover",
        // The owner's host was being replaced, scaled down, or drained, or
        // its worker drained.
        Drain = "drain",
    }
}

// What a worker counted for the durable shards it keeps or whose sandboxes
// run there since its last report, and the sizes it holds. A worker sends a
// report again with the same sequence number until the controller takes it,
// and the controller counts each sequence number of a worker once.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardReport {
    pub sequence: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shards: Vec<ShardUse>,

    // How long commits took to become durable, by class.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commit_times: Vec<ClassTimes>,

    // What the database of each key whose sandbox runs here holds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keys: Vec<KeySize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardUse {
    pub class: DurableClassId,

    pub shard: u16,

    // Requests to the shard's sandboxes that the worker passed on.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub requests: u64,

    // Commits acknowledged at a majority of the shard's replicas.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub commits: u64,

    // What the shard's objects hold, from the worker that keeps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClassTimes {
    pub class: DurableClassId,

    pub times: Times,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeySize {
    pub class: DurableClassId,

    pub key: String,

    pub generation: u64,

    pub bytes: u64,
}

// The most entries of each kind that one shard report holds; what is left
// goes in the next.
pub const MAX_REPORTED: usize = 1024;

impl Validate for ShardReport {
    fn validate(&self) -> Result<()> {
        if self.shards.len() > MAX_REPORTED
            || self.commit_times.len() > MAX_REPORTED
            || self.keys.len() > MAX_REPORTED
        {
            return Err(Error::invalid(format!(
                "a shard report holds at most {MAX_REPORTED} entries of each kind"
            )));
        }
        Ok(())
    }
}

// A shard that its owner's worker claimed at `generation` and copied to the
// replicas its route names, so that the leader may forget the replicas
// before them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Settled {
    pub class: DurableClassId,

    pub shard: u16,

    pub generation: u64,
}

// A request to the object `key` of a script class, as a worker passes it to
// the worker of the shard's owner, which checks that its owner still holds
// the shard at `generation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectCall {
    pub class: DurableClassId,

    pub key: String,

    pub shard: u16,

    pub generation: u64,
}

// A request to the sandbox of `key` of an image class, as a worker passes it
// to the worker that runs the sandbox, which checks that the sandbox is still
// the key's at `generation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SandboxCall {
    pub class: DurableClassId,

    pub key: String,

    pub generation: u64,
}

// What a worker saw of the sandboxes that run there since its last report:
// the requests that reached each, and whether a connection to it is open,
// so that the leader keeps it up without a commit for every request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Activity {
    pub class: DurableClassId,

    pub key: String,

    pub generation: u64,

    pub requests: u64,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub open: bool,
}

// The alarm a sandbox's storage holds after a commit or a read, as its
// worker saw it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeyAlarm {
    pub class: DurableClassId,

    pub key: String,

    pub generation: u64,

    // None once it is cleared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<UnixMillis>,
}

// The shard of a class with storage that holds `key`: the first two bytes of the
// key's SHA-256, big-endian, modulo the class's shards.
pub fn shard_of(key: &str, shards: u16) -> u16 {
    let digest = Sha256::digest(key.as_bytes());
    u16::from_be_bytes([digest[0], digest[1]]) % shards.max(1)
}

// The instance name of a class's sandbox for `key`, the same each time.
pub fn instance_name(class: &Name, key: &str) -> Result<Name> {
    DURABLE_KEY.validate(key)?;
    let digest = ContentDigest::of(key.as_bytes());
    Name::create(format!("{class}-{}", &digest.hex()[..KEY_HASH_LEN]))
}

// `class/key`, as the CLI writes a sandbox.
pub fn parse_target(value: &str) -> Result<(&str, &str)> {
    let (class, key) = value
        .split_once('/')
        .ok_or_else(|| Error::invalid("a durable sandbox is written CLASS/KEY"))?;
    SELECTOR.validate(class)?;
    DURABLE_KEY.validate(key)?;
    Ok((class, key))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClassRequest {
    pub request_id: RequestId,

    pub spec: ClassSpec,
}

// What `capsid durable rm` removed: a sandbox durable's record, which
// stops its sandbox, or the storage of a script durable's key, which starts
// again empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum Removed {
    Sandbox(Box<Durable>),

    Stored(StoredKey),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredKey {
    pub class: DurableClassId,

    pub key: String,
}

// A sandbox with its instance, when it has one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub durable: Durable,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<Instance>,
}

impl Inspection {
    // Running and ready for requests on the class port.
    pub fn ready(&self) -> bool {
        self.durable.state == State::Running
            && self.instance.as_ref().is_some_and(Instance::serves_traffic)
    }
}

// One object of a script class, as the host that owns its shard sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectState {
    pub class: DurableClassId,

    pub key: String,

    pub shard: u16,

    // The shard's generation at its owner.
    pub generation: u64,

    // Whether the object is in its host's memory.
    pub awake: bool,

    // The version of its last acknowledged commit: the generation it was
    // made at and its number; none before the first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored: Option<StoredState>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm_at: Option<UnixMillis>,

    pub sockets: u64,

    // Open sockets by tag.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, u64>,
}

// What the worker of a shard's owner keeps of one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredState {
    pub bytes: u64,

    pub generation: u64,

    pub sequence: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm_at: Option<UnixMillis>,
}

// What `capsid durable inspect` shows: a sandbox durable and its instance,
// or the object of a script durable.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum Inspected {
    Sandbox(Box<Inspection>),

    Object(ObjectState),
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_key_maps_to_one_valid_instance_name() -> Result {
        let class = Name::create("chat")?;
        let room = instance_name(&class, "room-42")?;
        assert_eq!(room, instance_name(&class, "room-42")?);
        assert_ne!(room, instance_name(&class, "room-43")?);
        assert!(room.as_str().starts_with("chat-"));
        assert!(instance_name(&class, "bad/key").is_err());
        assert!(instance_name(&class, "").is_err());
        Ok(())
    }

    fn class(definition: serde_json::Value) -> Result<ClassSpec> {
        Ok(serde_json::from_value(definition)?)
    }

    #[test]
    fn test_a_class_is_backed_by_an_image_or_a_script() -> Result {
        let image = class(serde_json::json!({"name":"chat","image":"python","port":8080}))?;
        image.validate()?;
        assert!(matches!(
            image.backing()?,
            Backing::Image {
                image: "python",
                ..
            }
        ));
        assert_eq!(image.storage_limit_mib(), None);
        assert_eq!(image.idle_ms(), DEFAULT_SANDBOX_IDLE_MS);

        let script = class(serde_json::json!({"name":"rooms","script":"chat","export":"Room"}))?;
        script.validate()?;
        assert!(matches!(
            script.backing()?,
            Backing::Script { export: "Room", .. }
        ));
        assert_eq!(script.shard_count(), DEFAULT_SHARDS);
        assert_eq!(script.storage_limit_mib(), Some(DEFAULT_STORAGE_MIB));
        assert_eq!(script.idle_ms(), DEFAULT_OBJECT_IDLE_MS);
        assert!(script.run(Name::create("probe")?, None).is_err());

        let sized = class(serde_json::json!({
            "name":"rooms","script":"chat","export":"Room","shards":1024,"storage_mib":10240
        }))?;
        sized.validate()?;
        assert_eq!(sized.shard_count(), MAX_SHARDS);
        assert_eq!(sized.fencing(), Fencing::Shard);

        // An image class with storage keeps it in shards, which its
        // sandboxes write, each fenced by its key's generation.
        let stored = class(serde_json::json!({
            "name":"chat","image":"python","port":8080,"storage_mib":16,"shards":8
        }))?;
        stored.validate()?;
        assert!(stored.has_shards() && !image.has_shards());
        assert_eq!(stored.shard_count(), 8);
        assert_eq!(stored.fencing(), Fencing::Key);
        Ok(())
    }

    #[test]
    fn test_a_class_refuses_both_backings_none_and_the_other_backings_fields() -> Result {
        for definition in [
            serde_json::json!({"name":"x","image":"python","port":8080,"script":"chat","export":"Room"}),
            serde_json::json!({"name":"x"}),
            serde_json::json!({"name":"x","image":"python"}),
            serde_json::json!({"name":"x","script":"chat"}),
            serde_json::json!({"name":"x","image":"python","port":8080,"export":"Room"}),
            serde_json::json!({"name":"x","image":"python","port":8080,"shards":4}),
            serde_json::json!({"name":"x","image":"python","port":8080,"storage_mib":8,"shards":0}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","port":8080}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","argv":["/bin/sh"]}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","serial":true}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","idle":"checkpoint"}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","runtime":"gvisor"}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","egress":"public"}),
            serde_json::json!({
                "name":"x","script":"chat","export":"Room","volume":{"size_mib":64,"path":"/data"}
            }),
            serde_json::json!({"name":"x","script":"chat","export":"Room","shards":0}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","shards":1025}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","storage_mib":0}),
            serde_json::json!({"name":"x","script":"chat","export":"Room","storage_mib":10241}),
            serde_json::json!({"name":"x","script":"chat","export":"default"}),
            serde_json::json!({"name":"x","script":"chat","export":"9Lives"}),
            serde_json::json!({"name":"x","script":"chat","export":"Room-1"}),
        ] {
            assert!(
                class(definition.clone())?.validate().is_err(),
                "accepted {definition}"
            );
        }

        let mut serial = class(serde_json::json!({"name":"x","image":"python","port":8080}))?;
        serial.serial = true;
        serial.storage_mib = Some(64);
        serial.validate()?;
        Ok(())
    }

    #[test]
    fn test_a_key_hashes_to_the_same_shard_everywhere() {
        assert_eq!(shard_of("room-42", 64), 25);
        assert_eq!(shard_of("room-43", 64), 32);
        assert_eq!(shard_of("a", 1024), 663);
        assert_eq!(shard_of("chat", 7), 0);
        assert_eq!(shard_of("room-42", 1), 0);
    }

    #[test]
    fn test_a_target_names_a_class_and_a_key() -> Result {
        assert_eq!(parse_target("chat/room.42")?, ("chat", "room.42"));
        assert!(parse_target("chat").is_err());
        assert!(parse_target("chat/a/b").is_err());
        Ok(())
    }
}
