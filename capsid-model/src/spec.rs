use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use capsid_core::{
    is_default, len_u64, named_enum, range,
    units::{DAY_MS, MINUTE_MS},
};
use capsid_protocol::{
    ContentDigest, MAX_ARG_BYTES, Probe, ProcessSettings, Signal,
    identity::Delivery,
    image::ImageDefaults,
    lifecycle::{DEFAULT_STOP_GRACE_MS, InitStep, Sidecar},
    secrets, validate_process_input,
};
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Name, PublishedPort, Resources, Runtime, Standby, Validate, VolumeMount,
    VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest, bucket, bundle, ca,
    cluster::Labels,
    dataset,
    durable::MAX_CLASSES,
    error::{Error, Result},
    event,
    image::PreparedRecord,
    kms, ledger,
    mounts::{Access, validate_disjoint},
    placement::{Priority, Rules},
    private_network::{Attachment, tcp_ports},
    reference::MAX_REFERENCE_BYTES,
    restart::Policy,
    runtime::Demand,
    validate_secrets,
    workload::{REPLICA_ENVIRONMENT, REPLICA_ORDINAL_ENVIRONMENT, WORKLOAD_ENVIRONMENT},
};

// The variables that name a workload's replica.
const IDENTITY: [&str; 3] = [
    WORKLOAD_ENVIRONMENT,
    REPLICA_ENVIRONMENT,
    REPLICA_ORDINAL_ENVIRONMENT,
];

fn exclusive_storage(volumes: usize, mut workspaces: impl Iterator<Item = Access>) -> bool {
    volumes > 0 || workspaces.any(|access| access == Access::ReadWrite)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ChildBudget {
    pub max: u16,

    pub vcpus: u16,

    pub memory_mib: u32,

    pub images: Vec<String>,
}

impl ChildBudget {
    pub const MAX_CHILDREN: u16 = 256;
}

impl Validate for ChildBudget {
    fn validate(&self) -> Result<()> {
        if self.max == 0
            || self.max > Self::MAX_CHILDREN
            || self.vcpus == 0
            || self.memory_mib == 0
            || self.images.is_empty()
        {
            return Err(Error::invalid(format!(
                "a children budget needs max between 1 and {}, vcpus, memory, and at least one image",
                Self::MAX_CHILDREN
            )));
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum PullPolicy {
        #[default]
        Missing = "missing",
        Never = "never",
    }
}

fn validate_image(image: &str) -> Result<()> {
    if image.is_empty() || image.len() > MAX_REFERENCE_BYTES || image.contains(['\0', '\r', '\n']) {
        return Err(Error::invalid("invalid image reference"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Launch {
    pub image: String,

    #[serde(default, skip_serializing_if = "is_default")]
    pub pull_policy: PullPolicy,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub argv: Vec<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "secrets::Delivery::is_empty")]
    pub secrets: secrets::Delivery,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_signal: Option<Signal>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Probe>,

    // Once the application is ready, a failing check stops it, and `restart`
    // starts it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness: Option<Probe>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub restart: Policy,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_ms: Option<u64>,

    // Commands that run to completion, in order, before the application.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub init: Vec<InitStep>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sidecars: Vec<Sidecar>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pre_stop: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_grace_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMountRequest>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeMountRequest>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<bundle::Mount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,

    // Guest ports a client reaches through the API, with no host listener.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exposed_ports: Vec<NonZeroU16>,

    // The kinds of its project's events the guest may read.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub events: BTreeSet<event::Kind>,

    // The functions of its project that the guest may call.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub functions: BTreeSet<Name>,

    // The durable classes of its project whose keys the guest may call.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub durables: BTreeSet<Name>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<ledger::Binding>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buckets: Vec<bucket::Binding>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kms: Vec<kms::Binding>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ca: Vec<ca::Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildBudget>,

    // Credentials naming the attempt that the guest agent writes and renews.
    #[serde(default, skip_serializing_if = "Delivery::is_empty")]
    pub identity: Delivery,

    #[serde(default)]
    pub resources: Resources,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "is_default")]
    pub placement: Rules,

    // Which instances this one may displace when a worker has no room, and
    // whether any instance of a higher priority may displace this one.
    #[serde(default, skip_serializing_if = "is_default")]
    pub priority: Priority,

    #[serde(default, skip_serializing_if = "is_default")]
    pub preemptible: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub datasets: Vec<dataset::Mount>,

    // For the owner's accounting; usage can be read by tag.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub tags: Labels,
}

impl Launch {
    pub fn new(image: String) -> Self {
        Self {
            image,
            pull_policy: PullPolicy::default(),
            entrypoint: None,
            argv: Vec::new(),
            environment: BTreeMap::new(),
            secrets: secrets::Delivery::default(),
            working_directory: None,
            user: None,
            stop_signal: None,
            readiness: None,
            liveness: None,
            restart: Policy::default(),
            lifetime_ms: None,
            init: Vec::new(),
            sidecars: Vec::new(),
            pre_stop: Vec::new(),
            stop_grace_ms: None,
            workspaces: Vec::new(),
            mounts: Vec::new(),
            bundles: Vec::new(),
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            events: BTreeSet::new(),
            functions: BTreeSet::new(),
            durables: BTreeSet::new(),
            private_network: None,
            egress: EgressPolicy::default(),
            ledgers: Vec::new(),
            buckets: Vec::new(),
            kms: Default::default(),
            ca: Default::default(),
            children: None,
            identity: Delivery::default(),
            resources: Resources::default(),
            runtime: Runtime::default(),
            placement: Rules::default(),
            priority: Priority::default(),
            preemptible: false,
            datasets: Vec::new(),
            tags: Labels::default(),
        }
    }

    pub fn has_exclusive_storage(&self) -> bool {
        exclusive_storage(
            self.mounts.len(),
            self.workspaces.iter().map(|mount| mount.access),
        )
    }

    // The process settings of `defaults` with what the launch sets itself.
    pub fn process(&self, defaults: ProcessSettings) -> ProcessSettings {
        let mut process = defaults;
        process.readiness.clone_from(&self.readiness);
        process.liveness.clone_from(&self.liveness);
        if let Some(value) = &self.user {
            process.user.clone_from(value);
        }

        if let Some(value) = &self.working_directory {
            process.working_directory.clone_from(value);
        }

        if let Some(signal) = self.stop_signal {
            process.stop_signal = signal;
        }

        process.init.clone_from(&self.init);
        process.sidecars.clone_from(&self.sidecars);
        process.pre_stop.clone_from(&self.pre_stop);
        process.stop_grace_ms = self.stop_grace_ms.unwrap_or(DEFAULT_STOP_GRACE_MS);
        process
    }
}

impl Validate for Launch {
    fn validate(&self) -> Result<()> {
        validate_image(&self.image)?;
        if self
            .entrypoint
            .as_ref()
            .is_some_and(|value| value.len() > MAX_ARG_BYTES || value.contains('\0'))
        {
            return Err(Error::invalid("invalid entrypoint override"));
        }

        VolumeMountRequest::validate_all(&self.mounts)?;
        WorkspaceMountRequest::validate_all(&self.workspaces)?;
        Shared {
            argv: &self.argv,
            environment: &self.environment,
            secrets: &self.secrets,
            process: &self.process(ProcessSettings::default()),
            restart: self.restart,
            lifetime_ms: self.lifetime_ms,
            volumes: targets(&self.mounts, |mount| &mount.target),
            workspaces: targets(&self.workspaces, |mount| &mount.target),
            bundles: &self.bundles,
            datasets: &self.datasets,
            published_ports: &self.published_ports,
            exposed_ports: &self.exposed_ports,
            durables: &self.durables,
            private_network: self.private_network.as_ref(),
            egress: self.egress,
            ledgers: &self.ledgers,
            buckets: &self.buckets,
            kms: &self.kms,
            ca: &self.ca,
            children: self.children.as_ref(),
            identity: &self.identity,
            resources: &self.resources,
            runtime: self.runtime,
            placement: &self.placement,
        }
        .check()
    }
}

fn targets<T>(mounts: &[T], target: impl Fn(&T) -> &String) -> Vec<&str> {
    mounts.iter().map(|mount| target(mount).as_str()).collect()
}

// What a launch and the instance it becomes have in common, so that both pass
// the same checks. They declare the fields twice because `RunSpec` flattens
// `Launch` and refuses unknown fields, which serde can't do through a second
// flattened struct.
struct Shared<'a> {
    argv: &'a [String],
    environment: &'a BTreeMap<String, String>,
    secrets: &'a secrets::Delivery,
    process: &'a ProcessSettings,
    restart: Policy,
    lifetime_ms: Option<u64>,
    // Where the volumes and workspaces are mounted.
    volumes: Vec<&'a str>,
    workspaces: Vec<&'a str>,
    bundles: &'a [bundle::Mount],
    datasets: &'a [dataset::Mount],
    published_ports: &'a [PublishedPort],
    exposed_ports: &'a [NonZeroU16],
    durables: &'a BTreeSet<Name>,
    private_network: Option<&'a Attachment>,
    egress: EgressPolicy,
    ledgers: &'a [ledger::Binding],
    buckets: &'a [bucket::Binding],
    kms: &'a [kms::Binding],
    ca: &'a [ca::Binding],
    children: Option<&'a ChildBudget>,
    identity: &'a Delivery,
    resources: &'a Resources,
    runtime: Runtime,
    placement: &'a Rules,
}

impl Shared<'_> {
    fn check(&self) -> Result<()> {
        self.runtime.check(&Demand {
            egress: self.egress,
            private_network: self.private_network.is_some(),
            volumes: !self.volumes.is_empty(),
            workspaces: !self.workspaces.is_empty(),
            datasets: self.datasets,
            vcpus: self.resources.vcpus,
            gpus: self.resources.gpu.is_some(),
            shared_memory: self.resources.shm_mib.is_some(),
            published_ports: self.published_ports,
        })?;
        self.resources.validate()?;
        self.placement.validate()?;
        self.check_process()?;
        self.check_mounts()?;
        self.check_access()?;

        PublishedPort::validate_all(self.published_ports)?;
        if let Some(attachment) = self.private_network {
            attachment.validate()?;
        }

        tcp_ports(
            self.published_ports,
            self.exposed_ports,
            self.private_network,
        )?;
        Ok(())
    }

    fn check_process(&self) -> Result<()> {
        validate_process_input(self.argv, self.environment)?;
        validate_secrets(self.secrets, self.environment)?;
        self.process.validate()?;
        if self.process.liveness.is_some() && self.restart.is_never() {
            return Err(Error::invalid(
                "a liveness check stops the application for its restart policy to replace; set restart to on_failure or unless_stopped",
            ));
        }

        if let Some(lifetime) = self.lifetime_ms {
            range::check("lifetime_ms", lifetime, 1..=MAX_LIFETIME_MS)?;
        }
        Ok(())
    }

    fn check_mounts(&self) -> Result<()> {
        validate_disjoint(
            self.workspaces.iter().copied(),
            self.volumes.iter().copied(),
        )?;
        let mut taken = self.workspaces.clone();
        taken.extend(&self.volumes);
        bundle::Mount::validate_all(self.bundles)?;
        bundle::validate_disjoint(self.bundles, taken.iter().copied())?;
        taken.extend(targets(self.bundles, |mount| &mount.target));
        dataset::Mount::validate_all(self.datasets, taken)?;
        if self.datasets.iter().any(dataset::Mount::writes) && !self.restart.is_never() {
            return Err(Error::invalid(
                "a new version of a dataset is published when its sandbox ends; set restart to never",
            ));
        }
        Ok(())
    }

    // What the guest may reach through the guest API.
    fn check_access(&self) -> Result<()> {
        if len_u64(self.durables.len()) > MAX_CLASSES {
            return Err(Error::invalid(format!(
                "a launch names at most {MAX_CLASSES} durable classes"
            )));
        }

        ledger::Binding::validate_all(self.ledgers)?;
        bucket::Binding::validate_all(self.buckets)?;
        kms::Binding::validate_all(self.kms)?;
        ca::Binding::validate_all(self.ca)?;
        if let Some(budget) = self.children {
            budget.validate()?;
        }

        self.identity.validate()?;
        ca::validate_delivery(self.identity)
    }
}

// An attempt runs at most this long; the supervisor stops it then.
const MAX_LIFETIME_MS: u64 = 30 * DAY_MS;

const MIN_SLEEP_AFTER_MS: u64 = MINUTE_MS;

const MAX_SLEEP_AFTER_MS: u64 = 30 * DAY_MS;

// How long a call waits for the sandbox that it wakes.
pub const WAKE_WAIT_MS: u64 = 2 * MINUTE_MS;

// The flattened launch takes its own fields; what is left over is unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RunSpec {
    pub name: Name,

    #[serde(default, skip_serializing_if = "is_default")]
    pub auto_remove: bool,

    // How long the sandbox may sit idle before it sleeps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep_after_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub standby: Standby,

    // How long after one save a sandbox with a standby while it runs gets the
    // next.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_every_ms: Option<u64>,

    #[serde(flatten)]
    pub launch: Launch,
}

impl RunSpec {
    pub fn new(name: Name, launch: Launch) -> Self {
        Self {
            name,
            auto_remove: false,
            sleep_after_ms: None,
            standby: Standby::None,
            standby_every_ms: None,
            launch,
        }
    }

    // The image's defaults apply where the run leaves a setting out.
    pub fn resolve(&self, prepared: &PreparedRecord) -> Result<InstanceSpec> {
        let defaults = &prepared.defaults;
        let launch = &self.launch;
        let process = launch.process(process_defaults(defaults)?);
        process.validate()?;
        validate_secrets(&launch.secrets, &launch.environment)?;
        let mut environment = defaults.environment.clone();
        environment.retain(|name, _| !launch.secrets.environment.contains_key(name));
        environment.extend(launch.environment.clone());
        Ok(InstanceSpec {
            name: self.name.clone(),
            image: prepared.id.clone(),
            image_mib: prepared.stored_mib,
            argv: defaults.resolve_argv(&launch.argv, launch.entrypoint.as_deref()),
            environment,
            secrets: launch.secrets.clone(),
            process,
            restart: launch.restart,
            lifetime_ms: launch.lifetime_ms,
            sleep_after_ms: self.sleep_after_ms,
            standby: self.standby,
            standby_every_ms: self.standby_every_ms,
            auto_remove: self.auto_remove,
            workspaces: Vec::new(),
            mounts: Vec::new(),
            bundles: launch.bundles.clone(),
            published_ports: launch.published_ports.clone(),
            exposed_ports: launch.exposed_ports.clone(),
            events: launch.events.clone(),
            functions: launch.functions.clone(),
            durables: launch.durables.clone(),
            private_network: launch.private_network.clone(),
            egress: launch.egress,
            ledgers: launch.ledgers.clone(),
            buckets: launch.buckets.clone(),
            kms: launch.kms.clone(),
            ca: launch.ca.clone(),
            children: launch.children.clone(),
            identity: launch.identity.clone(),
            resources: launch.resources.clone(),
            runtime: launch.runtime,
            placement: launch.placement.clone(),
            priority: launch.priority,
            preemptible: launch.preemptible,
            datasets: launch.datasets.clone(),
            tags: launch.tags.clone(),
        })
    }
}

impl Validate for RunSpec {
    fn validate(&self) -> Result<()> {
        let launch = &self.launch;
        launch.restart.check(self.auto_remove)?;
        Sleeper {
            runtime: launch.runtime,
            auto_remove: self.auto_remove,
            workspaces: !launch.workspaces.is_empty(),
            credentials: !launch.secrets.credentials.is_empty(),
            pinned: launch.placement.node.is_some(),
        }
        .check(self.sleep_after_ms, self.standby)?;
        self.standby.check(self.standby_every_ms)?;
        launch.validate()
    }
}

// What decides whether a sandbox may sleep: it sleeps in an in-place
// checkpoint, so it takes what one takes.
struct Sleeper {
    runtime: Runtime,
    auto_remove: bool,
    workspaces: bool,
    credentials: bool,
    pinned: bool,
}

impl Sleeper {
    fn check(&self, sleep_after_ms: Option<u64>, standby: Standby) -> Result<()> {
        if sleep_after_ms.is_none() && standby == Standby::None {
            return Ok(());
        }

        if let Some(after) = sleep_after_ms {
            validate_sleep_after(after)?;
        }

        let refused = if self.runtime != Runtime::Firecracker {
            Some("only a Firecracker sandbox can sleep or have a standby")
        } else if self.auto_remove {
            Some("a sandbox removed when it stops can't sleep or have a standby")
        } else if self.workspaces {
            Some("a sandbox with shared workspaces can't sleep or have a standby")
        } else if self.credentials {
            Some("a sandbox with issued credentials can't sleep or have a standby")
        } else if standby != Standby::None && self.pinned {
            Some("a sandbox pinned to a worker can't have a standby on another one")
        } else {
            None
        };
        refused.map_or(Ok(()), |reason| Err(Error::invalid(reason)))
    }
}

pub(crate) fn validate_sleep_after(after_ms: u64) -> Result<()> {
    range::check(
        "sleep_after_ms",
        after_ms,
        MIN_SLEEP_AFTER_MS..=MAX_SLEEP_AFTER_MS,
    )?;
    Ok(())
}

pub fn process_defaults(defaults: &ImageDefaults) -> Result<ProcessSettings> {
    let settings = ProcessSettings {
        user: defaults.user.clone(),
        working_directory: defaults.working_directory.clone(),
        stop_signal: defaults.stop_signal.parse()?,
        ..ProcessSettings::default()
    };
    settings.validate()?;
    Ok(settings)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InstanceSpec {
    pub name: Name,

    pub image: ContentDigest,

    // What the image takes on a worker that does not have it yet.
    #[serde(default, skip_serializing_if = "is_default")]
    pub image_mib: u64,

    pub argv: Vec<String>,

    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "secrets::Delivery::is_empty")]
    pub secrets: secrets::Delivery,

    #[serde(default)]
    pub process: ProcessSettings,

    #[serde(default, skip_serializing_if = "is_default")]
    pub restart: Policy,

    #[serde(default, skip_serializing_if = "is_default")]
    pub auto_remove: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep_after_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub standby: Standby,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_every_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeMount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<bundle::Mount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exposed_ports: Vec<NonZeroU16>,

    // The kinds of its project's events the guest may read.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub events: BTreeSet<event::Kind>,

    // The functions of its project that the guest may call.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub functions: BTreeSet<Name>,

    // The durable classes of its project whose keys the guest may call.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub durables: BTreeSet<Name>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<ledger::Binding>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buckets: Vec<bucket::Binding>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kms: Vec<kms::Binding>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ca: Vec<ca::Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildBudget>,

    #[serde(default, skip_serializing_if = "Delivery::is_empty")]
    pub identity: Delivery,

    pub resources: Resources,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "is_default")]
    pub placement: Rules,

    // Which instances this one may displace when a worker has no room, and
    // whether any instance of a higher priority may displace this one.
    #[serde(default, skip_serializing_if = "is_default")]
    pub priority: Priority,

    #[serde(default, skip_serializing_if = "is_default")]
    pub preemptible: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub datasets: Vec<dataset::Mount>,

    // For the owner's accounting; usage can be read by tag.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub tags: Labels,
}

impl InstanceSpec {
    // Checks that a restore of a checkpoint captured with `captured` may run
    // as this spec. What the guest's memory already holds must match: the
    // image, the command, its environment and secrets, the resources, and
    // where each volume and dataset is mounted. A fork or a seeded replica
    // has its own name, placement, tags, network attachment, volumes, and time
    // to sleep after.
    pub fn check_restorable_as(&self, captured: &Self) -> Result<()> {
        let mut expected = captured.clone();
        expected.name.clone_from(&self.name);
        expected.placement.clone_from(&self.placement);
        expected.tags.clone_from(&self.tags);
        expected.private_network.clone_from(&self.private_network);
        expected.sleep_after_ms = self.sleep_after_ms;
        expected.standby = self.standby;
        expected.standby_every_ms = self.standby_every_ms;
        // A replica's identity, like its name, is its own; the restored memory
        // holds the source's.
        for name in IDENTITY {
            match self.environment.get(name) {
                Some(value) => expected.environment.insert(name.to_owned(), value.clone()),
                None => expected.environment.remove(name),
            };
        }

        if expected.mounts.len() == self.mounts.len() {
            for (expected, own) in expected.mounts.iter_mut().zip(&self.mounts) {
                expected.volume = own.volume;
            }
        }

        if expected == *self {
            return Ok(());
        }

        let (serde_json::Value::Object(expected), serde_json::Value::Object(own)) = (
            serde_json::to_value(&expected)?,
            serde_json::to_value(self)?,
        ) else {
            return Err(Error::internal("an instance spec is not an object"));
        };
        let field = expected
            .iter()
            .find(|(field, value)| own.get(*field) != Some(value))
            .or_else(|| own.iter().find(|(field, _)| !expected.contains_key(*field)))
            .map_or("configuration", |(field, _)| field.as_str());
        Err(Error::conflict(format!(
            "the checkpoint was captured with another {field}"
        )))
    }

    // Whether this is the captured spec of the same instance, which may have
    // moved to another worker since, with its volumes.
    pub fn continues(&self, captured: &Self) -> bool {
        let mut expected = captured.clone();
        expected.placement.node = self.placement.node;
        if expected.mounts.len() == self.mounts.len() {
            for (expected, own) in expected.mounts.iter_mut().zip(&self.mounts) {
                expected.volume = own.volume;
            }
        }
        expected == *self
    }

    pub fn has_exclusive_storage(&self) -> bool {
        exclusive_storage(
            self.mounts.len(),
            self.workspaces.iter().map(|mount| mount.access),
        )
    }

    pub fn tcp_ports(&self) -> Result<BTreeSet<NonZeroU16>> {
        tcp_ports(
            &self.published_ports,
            &self.exposed_ports,
            self.private_network.as_ref(),
        )
    }
}

impl Validate for InstanceSpec {
    fn validate(&self) -> Result<()> {
        if self.argv.first().is_none_or(String::is_empty) {
            return Err(Error::invalid(
                "an instance needs a command to run, from its spec or its image",
            ));
        }

        self.restart.check(self.auto_remove)?;
        Sleeper {
            runtime: self.runtime,
            auto_remove: self.auto_remove,
            workspaces: !self.workspaces.is_empty(),
            credentials: !self.secrets.credentials.is_empty(),
            pinned: self.placement.node.is_some(),
        }
        .check(self.sleep_after_ms, self.standby)?;
        self.standby.check(self.standby_every_ms)?;
        VolumeMount::validate_all(&self.mounts)?;
        WorkspaceMount::validate_all(&self.workspaces)?;
        Shared {
            argv: &self.argv,
            environment: &self.environment,
            secrets: &self.secrets,
            process: &self.process,
            restart: self.restart,
            lifetime_ms: self.lifetime_ms,
            volumes: targets(&self.mounts, |mount| &mount.target),
            workspaces: targets(&self.workspaces, |mount| &mount.target),
            bundles: &self.bundles,
            datasets: &self.datasets,
            published_ports: &self.published_ports,
            exposed_ports: &self.exposed_ports,
            durables: &self.durables,
            private_network: self.private_network.as_ref(),
            egress: self.egress,
            ledgers: &self.ledgers,
            buckets: &self.buckets,
            kms: &self.kms,
            ca: &self.ca,
            children: self.children.as_ref(),
            identity: &self.identity,
            resources: &self.resources,
            runtime: self.runtime,
            placement: &self.placement,
        }
        .check()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NamedCreation {
    pub run: RunSpec,

    pub manifest: ContentDigest,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;
    use crate::{NetworkId, testing::instance_spec};

    #[test]
    fn test_run_specs_reject_unknown_fields_and_need_an_image() -> Result {
        let spec: RunSpec = serde_json::from_value(serde_json::json!({
            "name": "web", "image": "alpine", "argv": ["sh"], "published_ports": ["8080:80"],
            "resources": {"vcpus": 2}
        }))?;
        assert_eq!(spec.launch.resources.vcpus, 2);
        assert_eq!(
            spec.launch.resources.memory_mib,
            Resources::default().memory_mib
        );
        assert_eq!(spec.launch.egress, EgressPolicy::None);
        assert!(spec.validate().is_ok());
        assert_eq!(
            serde_json::from_value::<RunSpec>(serde_json::to_value(&spec)?)?,
            spec
        );
        for value in [
            serde_json::json!({"name": "web", "image": "alpine", "typo": true}),
            serde_json::json!({"name": "web"}),
        ] {
            assert!(serde_json::from_value::<RunSpec>(value).is_err());
        }
        Ok(())
    }

    #[test]
    fn test_host_runtime_takes_only_what_needs_no_isolation() -> Result {
        let host = |extra: serde_json::Value| -> Result<RunSpec> {
            let mut value = serde_json::json!({
                "name": "web", "image": "alpine", "runtime": "host", "egress": "public",
                "published_ports": ["8080:8080"]
            });
            if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
                value.extend(extra.clone());
            }
            Ok(serde_json::from_value(value)?)
        };
        assert!(host(serde_json::json!({}))?.validate().is_ok());
        for (extra, refusal) in [
            (serde_json::json!({"egress": "none"}), "egress policy"),
            (
                serde_json::json!({"published_ports": ["8080:80"]}),
                "80 cannot become 8080",
            ),
            (serde_json::json!({"resources": {"gpu": {}}}), "GPUs"),
            (
                serde_json::json!({"mounts": [{"volume": "data", "target": "/data"}]}),
                "volumes",
            ),
        ] {
            let error = host(extra)?.validate().err().map(|error| error.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|error| error.contains(refusal)),
                "{error:?} does not mention {refusal}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_lifecycle_settings_reach_the_process_with_the_default_grace() -> Result {
        let spec: RunSpec = serde_json::from_value(serde_json::json!({
            "name": "web", "image": "alpine",
            "init": [{"name": "migrate", "argv": ["/app/migrate"], "timeout_ms": 60000}],
            "sidecars": [{"name": "shipper", "argv": ["/app/ship"],
                          "readiness": {"kind": "file", "path": "/tmp/shipping"}}],
            "pre_stop": ["/app/drain"]
        }))?;
        assert!(spec.validate().is_ok());
        let defaults = ImageDefaults {
            entrypoint: Vec::new(),
            command: vec!["/app/serve".to_owned()],
            environment: BTreeMap::new(),
            working_directory: "/".to_owned(),
            user: "0".to_owned(),
            stop_signal: "SIGTERM".to_owned(),
        };
        let resolved = spec.resolve(&PreparedRecord {
            id: ContentDigest::of(b"image"),
            manifest: ContentDigest::of(b"manifest"),
            defaults,
            stored_mib: 20,
            assets: "assets".to_owned(),
            conversion: None,
        })?;
        assert_eq!(resolved.image_mib, 20);
        assert_eq!(resolved.process.init, spec.launch.init);
        assert_eq!(resolved.process.sidecars, spec.launch.sidecars);
        assert_eq!(resolved.process.pre_stop, ["/app/drain"]);
        assert_eq!(resolved.process.stop_grace_ms, DEFAULT_STOP_GRACE_MS);

        let mut long = spec.clone();
        long.launch.stop_grace_ms = Some(600_000);
        assert!(long.validate().is_err());
        let mut clash = spec;
        clash.launch.sidecars[0].name = "migrate".to_owned();
        assert!(clash.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_sleep_after_takes_a_minute_to_thirty_days_and_what_an_in_place_checkpoint_takes()
    -> Result {
        let run = |extra: serde_json::Value| -> Result<RunSpec> {
            let mut value = serde_json::json!({
                "name": "agent", "image": "alpine", "sleep_after_ms": MINUTE_MS
            });
            if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
                value.extend(extra.clone());
            }
            Ok(serde_json::from_value(value)?)
        };
        assert!(run(serde_json::json!({}))?.validate().is_ok());
        assert!(
            run(serde_json::json!({"sleep_after_ms": MAX_SLEEP_AFTER_MS}))?
                .validate()
                .is_ok()
        );
        // It wakes into a new attempt, which the network routes as any other.
        assert!(
            run(serde_json::json!({"private_network": {"network": NetworkId::new()}}))?
                .validate()
                .is_ok()
        );
        for (extra, refusal) in [
            (
                serde_json::json!({"sleep_after_ms": MINUTE_MS - 1}),
                "sleep_after_ms must be between",
            ),
            (
                serde_json::json!({"sleep_after_ms": MAX_SLEEP_AFTER_MS + 1}),
                "sleep_after_ms must be between",
            ),
            (serde_json::json!({"runtime": "gvisor"}), "Firecracker"),
            (
                serde_json::json!({"auto_remove": true}),
                "removed when it stops",
            ),
            (
                serde_json::json!({"workspaces": [{"workspace": "shared", "target": "/shared"}]}),
                "shared workspaces",
            ),
        ] {
            let error = run(extra)?.validate().err().map(|error| error.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|error| error.contains(refusal)),
                "{error:?} does not mention {refusal}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_an_instance_passes_the_checks_of_a_launch() -> Result {
        let valid = instance_spec();
        assert!(valid.validate().is_ok());
        let budget = ChildBudget {
            max: 0,
            vcpus: 1,
            memory_mib: 128,
            images: vec!["alpine".to_owned()],
        };
        let kms: kms::Binding = "orders".parse()?;
        for (broken, refusal) in [
            (
                InstanceSpec {
                    argv: Vec::new(),
                    ..valid.clone()
                },
                "needs a command",
            ),
            (
                InstanceSpec {
                    argv: vec![String::new()],
                    ..valid.clone()
                },
                "needs a command",
            ),
            (
                InstanceSpec {
                    children: Some(budget),
                    ..valid.clone()
                },
                "children budget",
            ),
            (
                InstanceSpec {
                    kms: vec![kms.clone(), kms],
                    ..valid.clone()
                },
                "bound twice",
            ),
            (
                InstanceSpec {
                    process: ProcessSettings {
                        liveness: Some(Probe::http("8080:/health")?),
                        ..valid.process.clone()
                    },
                    ..valid.clone()
                },
                "liveness check",
            ),
            (
                InstanceSpec {
                    datasets: vec!["models:new=/models".parse()?],
                    runtime: Runtime::Gvisor,
                    restart: Policy::OnFailure,
                    ..valid
                },
                "set restart to never",
            ),
        ] {
            let error = broken.validate().err().map(|error| error.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|error| error.contains(refusal)),
                "{error:?} does not mention {refusal}"
            );
        }
        Ok(())
    }
}
