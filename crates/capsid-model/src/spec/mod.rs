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
    boot::CONTAINERS_DIRECTORY,
    identity::Delivery,
    image::ImageDefaults,
    lifecycle::{DEFAULT_STOP_GRACE_MS, InitStep, Sidecar},
    path, secrets, validate_process_input,
};
use serde::{Deserialize, Serialize};

use crate::{
    Egress, EgressPolicy, Name, PublishedPort, Resources, Runtime, Validate, VolumeId, VolumeMount,
    VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest, bucket, bundle, ca, checkpoint,
    cluster::Labels,
    dataset,
    durable::MAX_CLASSES,
    error::{Error, Result},
    event,
    image::Image,
    kms, ledger,
    mounts::{Access, validate_disjoint},
    placement::{Priority, Rules},
    private_network::{Attachment, NetworkTarget, tcp_ports},
    registry::MAX_REFERENCE_BYTES,
    restart::Policy,
    runtime::Demand,
    secrets::validate_secrets,
    standby::Standby,
    volume::Rebuild,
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
    const MAX_CHILDREN: u16 = 256;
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

    // Whether to pull an image that isn't there; it is pulled by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_policy: Option<PullPolicy>,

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

    // The application runs containers of its own.
    #[serde(default, skip_serializing_if = "is_default")]
    pub containers: bool,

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

    // A VNC server in it shows a screen at `SCREEN_PORT`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub screen: bool,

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
    pub private_network: Option<Attachment<NetworkTarget>>,

    #[serde(default)]
    pub egress: Egress,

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

    #[serde(default, skip_serializing_if = "is_default")]
    pub checkpoint: checkpoint::Settings,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub datasets: Vec<dataset::Mount>,

    // For the owner's accounting; usage can be read by tag.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub tags: Labels,
}

impl Launch {
    // The attachment, once the network's name was resolved to its ID.
    pub fn private_attachment(&self) -> Result<Option<Attachment>> {
        self.private_network
            .clone()
            .map(Attachment::try_from)
            .transpose()
    }

    pub fn new(image: String) -> Self {
        Self {
            image,
            pull_policy: None,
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
            containers: false,
            workspaces: Vec::new(),
            mounts: Vec::new(),
            bundles: Vec::new(),
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            screen: false,
            events: BTreeSet::new(),
            functions: BTreeSet::new(),
            durables: BTreeSet::new(),
            private_network: None,
            egress: Egress::default(),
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
            checkpoint: checkpoint::Settings::default(),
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
        process.containers = self.containers;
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
        self.egress.validate()?;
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
            public_egress: self.egress == Egress::Public,
            ledgers: &self.ledgers,
            buckets: &self.buckets,
            kms: &self.kms,
            ca: &self.ca,
            children: self.children.as_ref(),
            identity: &self.identity,
            resources: &self.resources,
            runtime: self.runtime,
            placement: &self.placement,
            checkpoint: self.checkpoint,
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
struct Shared<'a, N> {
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

    private_network: Option<&'a Attachment<N>>,

    public_egress: bool,

    ledgers: &'a [ledger::Binding],

    buckets: &'a [bucket::Binding],

    kms: &'a [kms::Binding],

    ca: &'a [ca::Binding],

    children: Option<&'a ChildBudget>,

    identity: &'a Delivery,

    resources: &'a Resources,

    runtime: Runtime,

    placement: &'a Rules,

    checkpoint: checkpoint::Settings,
}

impl<N> Shared<'_, N> {
    fn check(&self) -> Result<()> {
        self.runtime.check(&Demand {
            public_egress: self.public_egress,
            private_network: self.private_network.is_some(),
            volumes: !self.volumes.is_empty(),
            workspaces: !self.workspaces.is_empty(),
            datasets: self.datasets,
            containers: self.process.containers,
            vcpus: self.resources.vcpus,
            gpus: self.resources.gpu.is_some(),
            shared_memory: self.resources.shm_mib.is_some(),
            published_ports: self.published_ports,
        })?;
        if self.runtime != Runtime::Firecracker
            && self.checkpoint != checkpoint::Settings::default()
        {
            return Err(Error::invalid(
                "track_changes and page_cache are for the checkpoints of a Firecracker sandbox",
            ));
        }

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
        if self.process.containers
            && taken
                .iter()
                .copied()
                .chain(targets(self.datasets, |mount| &mount.target))
                .any(|target| path::overlap(target, CONTAINERS_DIRECTORY))
        {
            return Err(Error::invalid(format!(
                "{CONTAINERS_DIRECTORY} is where the sandbox keeps its containers; mount nothing there"
            )));
        }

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
pub(crate) const MAX_LIFETIME_MS: u64 = 30 * DAY_MS;

const MIN_SLEEP_AFTER_MS: u64 = MINUTE_MS;

const MAX_SLEEP_AFTER_MS: u64 = 30 * DAY_MS;

// Where the VNC server of a sandbox with a screen listens, on its loopback.
pub const SCREEN_PORT: NonZeroU16 = NonZeroU16::MIN.saturating_add(5899);

// Where a browser's image passes clients of links on to its DevTools.
pub const DEVTOOLS_RELAY_PORT: NonZeroU16 = NonZeroU16::MIN.saturating_add(9222);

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
    pub fn resolve(&self, image: &Image) -> Result<InstanceSpec> {
        let defaults = &image.defaults;
        let launch = &self.launch;
        let process = launch.process(process_defaults(defaults)?);
        process.validate()?;
        validate_secrets(&launch.secrets, &launch.environment)?;
        let mut environment = defaults.environment.clone();
        environment.retain(|name, _| !launch.secrets.environment.contains_key(name));
        environment.extend(launch.environment.clone());
        Ok(InstanceSpec {
            name: self.name.clone(),
            image: image.id().clone(),
            image_mib: image.worker_mib(),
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
            rebuild: None,
            bundles: launch.bundles.clone(),
            published_ports: launch.published_ports.clone(),
            exposed_ports: launch.exposed_ports.clone(),
            screen: launch.screen,
            events: launch.events.clone(),
            functions: launch.functions.clone(),
            durables: launch.durables.clone(),
            private_network: launch.private_attachment()?,
            egress: launch.egress.policy()?,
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
            checkpoint: launch.checkpoint,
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
            gpu: launch.resources.gpu.is_some(),
            pinned: launch.placement.node.is_some(),
        }
        .check(&launch.resources, self.sleep_after_ms, self.standby)?;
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

    gpu: bool,

    pinned: bool,
}

impl Sleeper {
    fn check(
        &self,
        resources: &Resources,
        sleep_after_ms: Option<u64>,
        standby: Standby,
    ) -> Result<()> {
        if sleep_after_ms.is_none()
            && standby == Standby::None
            && resources.memory_reserve_mib.is_none()
        {
            return Ok(());
        }

        if let Some(after) = sleep_after_ms {
            validate_sleep_after(after)?;
        }

        let refused = if !self.runtime.saves() {
            Some(
                "only a sandbox in Firecracker or gVisor can sleep, have a standby, or reserve less memory",
            )
        } else if self.runtime != Runtime::Firecracker && standby == Standby::Always {
            Some("only a sandbox in Firecracker can have a standby while it runs")
        } else if self.gpu {
            Some("a sandbox with a GPU can't sleep, have a standby, or reserve less memory")
        } else if self.auto_remove {
            Some(
                "a sandbox removed when it stops can't sleep, have a standby, or reserve less memory",
            )
        } else if self.workspaces {
            Some(
                "a sandbox with shared workspaces can't sleep, have a standby, or reserve less memory",
            )
        } else if self.credentials {
            Some(
                "a sandbox with issued credentials can't sleep, have a standby, or reserve less memory",
            )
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

fn process_defaults(defaults: &ImageDefaults) -> Result<ProcessSettings> {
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

    // For a replica that can start on another worker with empty volumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebuild: Option<Rebuild>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<bundle::Mount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exposed_ports: Vec<NonZeroU16>,

    // A VNC server in it shows a screen at `SCREEN_PORT`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub screen: bool,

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

    #[serde(default, skip_serializing_if = "is_default")]
    pub checkpoint: checkpoint::Settings,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub datasets: Vec<dataset::Mount>,

    // For the owner's accounting; usage can be read by tag.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub tags: Labels,
}

impl InstanceSpec {
    // Whether it may fall asleep on its own: when nobody uses it, or when its
    // worker runs out of memory.
    pub fn may_sleep(&self) -> bool {
        self.sleep_after_ms.is_some() || self.resources.memory_reserve_mib.is_some()
    }

    // The volumes it mounts, in the order of its mounts.
    pub fn volumes(&self) -> impl Iterator<Item = VolumeId> {
        self.mounts.iter().map(|mount| mount.volume)
    }

    // Takes over what a change to an instance can make of its spec. A network
    // card is a part of the machine, so none comes or goes.
    pub fn adopt_changes(&mut self, changed: &Self) {
        self.tags.clone_from(&changed.tags);
        self.lifetime_ms = changed.lifetime_ms;
        self.sleep_after_ms = changed.sleep_after_ms;
        if self.has_network_card() == changed.has_network_card() {
            self.egress = changed.egress;
        }
    }

    pub fn has_network_card(&self) -> bool {
        self.egress != EgressPolicy::None
    }

    // Checks that a restore of a checkpoint captured with `captured` may run
    // as this spec. What the guest's memory already holds must match: the
    // image, the command, its environment and secrets, the resources, and
    // where each volume and dataset is mounted. A fork or a seeded replica
    // has its own name, placement, network attachment, ledgers, volumes, memory
    // reserve, checkpoint settings, and what a change can make of a spec, and its
    // screen is an entry in the edges' table.
    pub fn check_restorable_as(&self, captured: &Self) -> Result<()> {
        let mut expected = captured.clone();
        expected.name.clone_from(&self.name);
        expected.placement.clone_from(&self.placement);
        expected.adopt_changes(self);
        expected.private_network.clone_from(&self.private_network);
        expected.ledgers.clone_from(&self.ledgers);
        expected.rebuild.clone_from(&self.rebuild);
        expected.screen = self.screen;
        expected.standby = self.standby;
        expected.standby_every_ms = self.standby_every_ms;
        expected.checkpoint = self.checkpoint;
        expected.resources.memory_reserve_mib = self.resources.memory_reserve_mib;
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
    // changed since, and moved to another worker with its volumes.
    pub fn continues(&self, captured: &Self) -> bool {
        let mut expected = captured.clone();
        expected.adopt_changes(self);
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

    // Whether it may run only while its worker reaches a controller, since another
    // takes over from it once that has been silent for a while.
    pub fn leased(&self) -> bool {
        self.standby == Standby::Always
            || self.rebuild.as_ref().is_some_and(|rebuild| rebuild.leased)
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
            gpu: self.resources.gpu.is_some(),
            pinned: self.placement.node.is_some(),
        }
        .check(&self.resources, self.sleep_after_ms, self.standby)?;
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
            public_egress: self.egress == EgressPolicy::Public,
            ledgers: &self.ledgers,
            buckets: &self.buckets,
            kms: &self.kms,
            ca: &self.ca,
            children: self.children.as_ref(),
            identity: &self.identity,
            resources: &self.resources,
            runtime: self.runtime,
            placement: &self.placement,
            checkpoint: self.checkpoint,
        }
        .check()
    }
}

#[cfg(test)]
mod tests;
