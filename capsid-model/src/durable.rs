use std::{collections::BTreeMap, num::NonZeroU16};

use capsid_core::{
    named_enum, range,
    units::{DAY_MS, SECOND_MS},
};
use capsid_protocol::{ContentDigest, Probe};
use serde::{Deserialize, Serialize};

use crate::{
    CheckpointId, DURABLE_KEY, DurableClassId, DurableId, EgressPolicy, Instance, InstanceId,
    InstanceSpec, Launch, Name, ProjectId, PullPolicy, RequestId, Resources, RunSpec, Runtime,
    SELECTOR, Validate, VolumeId, VolumeMountRequest,
    access::Principal,
    error::{Error, Result},
    placement::Rules,
    time::UnixMillis,
    volume::Claim,
};

// The most classes the cluster holds across every project.
pub const MAX_CLASSES: u64 = 64;

// The most sandboxes, removed ones aside, that one class holds.
pub const MAX_DURABLES_PER_CLASS: u64 = 4096;

// A class name leaves room in an instance name for the key's hash.
const MAX_CLASS_NAME_LEN: usize = 50;

// Hex digits of the key's hash in the instance name.
const KEY_HASH_LEN: usize = 12;

const MIN_IDLE_MS: u64 = SECOND_MS;

const MAX_IDLE_MS: u64 = DAY_MS;

const MIN_READY_TIMEOUT_MS: u64 = 100;

pub const MAX_READY_TIMEOUT_MS: u64 = 600_000;

fn default_idle_ms() -> u64 {
    300_000
}

fn default_ready_timeout_ms() -> u64 {
    60_000
}

// How the sandboxes of a class start and when they stop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassSpec {
    pub name: Name,

    // A prepared image; a class never pulls.
    pub image: String,

    // The guest port that clients reach through `capsid durable forward` and
    // `fetch`.
    pub port: NonZeroU16,

    // A sandbox with no request for this long stops.
    #[serde(default = "default_idle_ms")]
    pub idle_ms: u64,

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

    #[serde(default)]
    pub resources: Resources,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Probe>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<Claim>,
}

// What an idle sandbox does. A checkpointed one resumes with its memory on the
// next request; when a capture or a restore fails, it stops or boots instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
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

        range::check("idle_ms", self.idle_ms, MIN_IDLE_MS..=MAX_IDLE_MS)?;
        range::check(
            "ready_timeout_ms",
            self.ready_timeout_ms,
            MIN_READY_TIMEOUT_MS..=MAX_READY_TIMEOUT_MS,
        )?;

        if self.idle == Idle::Checkpoint && self.runtime != Runtime::Firecracker {
            return Err(Error::unsupported(format!(
                "only the firecracker runtime keeps an idle sandbox's memory; with {}, use idle = \"stop\", which keeps its files",
                self.runtime
            )));
        }

        if let Some(volume) = &self.volume {
            volume.validate()?;
        }

        self.run(Name::create("probe")?, None).validate()
    }
}

impl ClassSpec {
    // The run of one sandbox, which mounts `volume` when the class has one.
    pub fn run(&self, name: Name, volume: Option<VolumeId>) -> RunSpec {
        let mounts = match (&self.volume, volume) {
            (Some(spec), Some(volume)) => vec![VolumeMountRequest {
                volume: volume.to_string(),
                target: spec.path.clone(),
                read_only: false,
            }],
            _ => Vec::new(),
        };
        RunSpec {
            name,
            auto_remove: false,
            launch: Launch {
                pull_policy: PullPolicy::Never,
                argv: self.argv.clone(),
                environment: self.environment.clone(),
                readiness: self.readiness.clone(),
                egress: self.egress,
                runtime: self.runtime,
                resources: self.resources.clone(),
                exposed_ports: vec![self.port],
                mounts,
                placement: self.placement.clone(),
                ..Launch::new(self.image.clone())
            },
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ClassState {
        Active = "active",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

    pub spec: ClassSpec,

    pub manifest: ContentDigest,

    pub sandbox: InstanceSpec,

    pub state: ClassState,

    pub created_at: UnixMillis,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

    // How many instances have served it; a move or a replacement adds one.
    pub generation: u64,

    // How many times its instance has started again after a stop or a
    // crash; with the generation, it keys the request IDs of its operations.
    pub cycle: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<VolumeId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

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

    // The sandbox stays up until this time; each request moves it later.
    pub active_until: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,

    pub created_at: UnixMillis,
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
#[serde(deny_unknown_fields)]
pub struct ClassRequest {
    pub request_id: RequestId,

    pub spec: ClassSpec,
}

// A sandbox with its instance, when it has one.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

    #[test]
    fn test_a_target_names_a_class_and_a_key() -> Result {
        assert_eq!(parse_target("chat/room.42")?, ("chat", "room.42"));
        assert!(parse_target("chat").is_err());
        assert!(parse_target("chat/a/b").is_err());
        Ok(())
    }
}
