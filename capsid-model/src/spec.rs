use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU16,
    str::FromStr,
};

use capsid_protocol::{
    ContentDigest, ExecOverrides, MAX_ARG_BYTES, Probe, ProcessSettings, Signal,
    identity::Delivery, image::ImageDefaults, secrets, validate_process_input,
};
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Isolation, Name, PublishedPort, Resources, Runtime, SELECTOR, Validate,
    VolumeMount, VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest, bundle,
    error::{Error, Result},
    is_default,
    ledger::Binding,
    mounts::{Access, validate_disjoint},
    private_network::{Attachment, tcp_ports},
    reference::MAX_REFERENCE_BYTES,
    restart::Policy,
    script, template, validate_secrets,
};

fn exclusive_storage(volumes: usize, mut workspaces: impl Iterator<Item = Access>) -> bool {
    volumes > 0 || workspaces.any(|access| access == Access::ReadWrite)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildBudget {
    pub max: u16,

    pub vcpus: u16,

    pub memory_mib: u32,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<String>,

    // Templates a child may start from, such as a function's packages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub templates: Vec<String>,
}

impl ChildBudget {
    pub const MAX_CHILDREN: u16 = 256;

    pub fn validate(&self) -> Result<()> {
        if self.max == 0
            || self.max > Self::MAX_CHILDREN
            || self.vcpus == 0
            || self.memory_mib == 0
            || self.images.is_empty() && self.templates.is_empty()
        {
            return Err(Error::invalid(format!(
                "a children budget needs max between 1 and {}, vcpus, memory, and at least one image or template",
                Self::MAX_CHILDREN
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullPolicy {
    #[default]
    Missing,

    Never,
}

impl FromStr for PullPolicy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "missing" => Ok(Self::Missing),
            "never" => Ok(Self::Never),
            _ => Err(Error::invalid("pull policy must be missing or never")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Image(String),

    Template(String),
}

impl<'de> Deserialize<'de> for Source {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Read named fields so nested flattening consumes only the source keys.
        #[derive(Deserialize)]
        struct Fields {
            image: Option<String>,
            template: Option<String>,
        }
        let fields = Fields::deserialize(deserializer)?;
        match (fields.image, fields.template) {
            (Some(image), None) => Ok(Self::Image(image)),
            (None, Some(template)) => Ok(Self::Template(template)),
            _ => Err(serde::de::Error::custom(
                "declare exactly one image or template source",
            )),
        }
    }
}

impl fmt::Display for Source {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Image(image) => write!(output, "image={image}"),
            Self::Template(template) => write!(output, "template={template}"),
        }
    }
}

impl Source {
    fn validate(&self, runtime: Runtime) -> Result<()> {
        match self {
            Self::Image(image)
                if image.is_empty()
                    || image.len() > MAX_REFERENCE_BYTES
                    || image.contains(['\0', '\r', '\n']) =>
            {
                Err(Error::invalid("invalid image reference"))
            }
            Self::Image(_) => Ok(()),
            Self::Template(template) => {
                SELECTOR.validate(template)?;
                if runtime != Runtime::Firecracker {
                    return Err(Error::unsupported(
                        "filesystem templates require the firecracker runtime",
                    ));
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Launch {
    #[serde(flatten)]
    pub source: Source,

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

    // The instance runs the project's scripts: it may load them through the
    // guest API, and the API reaches it on `script::CONTROL_PORT`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub script_host: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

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
    pub isolation: Isolation,
}

impl Launch {
    pub fn new(source: Source) -> Self {
        Self {
            source,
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
            workspaces: Vec::new(),
            mounts: Vec::new(),
            bundles: Vec::new(),
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            script_host: false,
            private_network: None,
            egress: EgressPolicy::default(),
            ledgers: Vec::new(),
            children: None,
            identity: Delivery::default(),
            resources: Resources::default(),
            runtime: Runtime::default(),
            isolation: Isolation::default(),
        }
    }

    pub fn has_exclusive_storage(&self) -> bool {
        exclusive_storage(
            self.mounts.len(),
            self.workspaces.iter().map(|mount| mount.access),
        )
    }
}

impl Validate for Launch {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        self.runtime.validate_isolation(self.isolation)?;
        self.source.validate(self.runtime)?;
        if let Some(attachment) = &self.private_network {
            attachment.validate()?;
        }

        validate_secrets(&self.secrets, &self.environment)?;
        validate_lifetime(self.lifetime_ms)?;
        Binding::validate_all(&self.ledgers)?;
        if let Some(budget) = &self.children {
            budget.validate()?;
        }

        self.identity.validate()?;
        if let Some(probe) = &self.readiness {
            probe.validate()?;
        }

        if let Some(probe) = &self.liveness {
            probe.validate_liveness()?;
            if self.restart.is_never() {
                return Err(Error::invalid(
                    "a liveness check stops the application for its restart policy to replace; set restart to on_failure or unless_stopped",
                ));
            }
        }

        VolumeMountRequest::validate_all(&self.mounts)?;
        WorkspaceMountRequest::validate_all(&self.workspaces)?;
        validate_disjoint(
            self.workspaces.iter().map(|mount| mount.target.as_str()),
            self.mounts.iter().map(|mount| mount.target.as_str()),
        )?;
        bundle::Mount::validate_all(&self.bundles)?;
        bundle::validate_disjoint(
            &self.bundles,
            self.workspaces
                .iter()
                .map(|mount| mount.target.as_str())
                .chain(self.mounts.iter().map(|mount| mount.target.as_str())),
        )?;
        PublishedPort::validate_all(&self.published_ports)?;
        tcp_ports(
            &self.published_ports,
            &self.exposed_ports,
            self.script_host,
            self.private_network.as_ref(),
        )?;
        self.resources.validate()?;
        validate_process_input(&self.argv, &self.environment)?;
        if self
            .entrypoint
            .as_ref()
            .is_some_and(|value| value.len() > MAX_ARG_BYTES || value.contains('\0'))
        {
            return Err(Error::invalid("invalid entrypoint override"));
        }

        ExecOverrides {
            user: self.user.clone(),
            working_directory: self.working_directory.clone(),
            environment: Default::default(),
        }
        .validate()?;
        Ok(())
    }
}

// An attempt runs at most this long; the supervisor stops it then.
const MAX_LIFETIME_MS: u64 = 30 * 24 * 60 * 60 * 1000;

fn validate_lifetime(lifetime_ms: Option<u64>) -> Result<()> {
    if lifetime_ms.is_some_and(|lifetime| lifetime == 0 || lifetime > MAX_LIFETIME_MS) {
        return Err(Error::invalid("lifetime must be between 1 ms and 30 days"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    pub name: Name,

    #[serde(default, skip_serializing_if = "is_default")]
    pub auto_remove: bool,

    #[serde(flatten)]
    pub launch: Launch,
}

impl RunSpec {
    // The image's defaults apply where the run leaves a setting out.
    pub fn resolve(
        &self,
        prepared: &ContentDigest,
        defaults: &ImageDefaults,
    ) -> Result<InstanceSpec> {
        let launch = &self.launch;
        let mut process = process_defaults(defaults)?;
        process.readiness = launch.readiness.clone();
        process.liveness = launch.liveness.clone();
        if let Some(value) = &launch.user {
            process.user.clone_from(value);
        }

        if let Some(value) = &launch.working_directory {
            process.working_directory.clone_from(value);
        }

        if let Some(signal) = launch.stop_signal {
            process.stop_signal = signal;
        }

        process.validate()?;
        validate_secrets(&launch.secrets, &launch.environment)?;
        let mut environment = defaults.environment.clone();
        environment.retain(|name, _| !launch.secrets.environment.contains_key(name));
        environment.extend(launch.environment.clone());
        Ok(InstanceSpec {
            name: self.name.clone(),
            image: prepared.clone(),
            argv: defaults.resolve_argv(&launch.argv, launch.entrypoint.as_deref()),
            environment,
            secrets: launch.secrets.clone(),
            process,
            restart: launch.restart,
            lifetime_ms: launch.lifetime_ms,
            auto_remove: self.auto_remove,
            workspaces: Vec::new(),
            mounts: Vec::new(),
            bundles: launch.bundles.clone(),
            template: None,
            published_ports: launch.published_ports.clone(),
            exposed_ports: launch.exposed_ports.clone(),
            script_host: launch.script_host,
            private_network: launch.private_network.clone(),
            egress: launch.egress,
            ledgers: launch.ledgers.clone(),
            children: launch.children.clone(),
            identity: launch.identity.clone(),
            resources: launch.resources.clone(),
            runtime: launch.runtime,
            isolation: launch.isolation,
        })
    }
}

impl Validate for RunSpec {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        self.launch.restart.validate(self.auto_remove)?;
        self.launch.validate()
    }
}

pub fn process_defaults(defaults: &ImageDefaults) -> Result<ProcessSettings> {
    let settings = ProcessSettings {
        user: defaults.user.clone(),
        working_directory: defaults.working_directory.clone(),
        stop_signal: defaults.stop_signal.parse()?,
        readiness: None,
        liveness: None,
    };
    settings.validate()?;
    Ok(settings)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceSpec {
    pub name: Name,

    pub image: ContentDigest,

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

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeMount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<bundle::Mount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<template::Disk>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exposed_ports: Vec<NonZeroU16>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub script_host: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildBudget>,

    #[serde(default, skip_serializing_if = "Delivery::is_empty")]
    pub identity: Delivery,

    pub resources: Resources,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "is_default")]
    pub isolation: Isolation,
}

impl InstanceSpec {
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
            self.script_host,
            self.private_network.as_ref(),
        )
    }

    // Whether a client may open `port` through the API: a published or an
    // exposed port, or a script host's control port.
    pub fn declares_port(&self, port: NonZeroU16) -> bool {
        (self.script_host && port == script::CONTROL_PORT)
            || self.exposed_ports.contains(&port)
            || self
                .published_ports
                .iter()
                .any(|declared| declared.guest_port == port)
    }
}

impl Validate for InstanceSpec {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        self.resources.validate()?;
        validate_process_input(&self.argv, &self.environment)?;
        validate_secrets(&self.secrets, &self.environment)?;
        self.process.validate()?;
        self.restart.validate(self.auto_remove)?;
        validate_lifetime(self.lifetime_ms)?;
        self.identity.validate()?;
        VolumeMount::validate_all(&self.mounts)?;
        WorkspaceMount::validate_all(&self.workspaces)?;
        validate_disjoint(
            self.workspaces.iter().map(|mount| mount.target.as_str()),
            self.mounts.iter().map(|mount| mount.target.as_str()),
        )?;
        bundle::Mount::validate_all(&self.bundles)?;
        bundle::validate_disjoint(
            &self.bundles,
            self.workspaces
                .iter()
                .map(|mount| mount.target.as_str())
                .chain(self.mounts.iter().map(|mount| mount.target.as_str())),
        )?;
        PublishedPort::validate_all(&self.published_ports)?;
        if self.template.is_some() && self.runtime != Runtime::Firecracker {
            return Err(Error::unsupported(
                "filesystem templates require the firecracker runtime",
            ));
        }

        if let Some(attachment) = &self.private_network {
            attachment.validate()?;
        }

        self.tcp_ports()?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedCreation {
    pub run: RunSpec,

    pub manifest: ContentDigest,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_run_specs_reject_unknown_fields_and_conflicting_sources() -> Result {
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
            serde_json::json!({"name": "web", "image": "alpine", "template": "python"}),
            serde_json::json!({"name": "web"}),
        ] {
            assert!(serde_json::from_value::<RunSpec>(value).is_err());
        }
        Ok(())
    }

    #[test]
    fn test_template_sources_require_firecracker() -> Result {
        let mut spec: RunSpec = serde_json::from_value(serde_json::json!({
            "name": "sandbox", "template": "python"
        }))?;
        assert!(spec.validate().is_ok());
        spec.launch.runtime = Runtime::Docker;
        assert!(spec.validate().is_err());
        Ok(())
    }
}
