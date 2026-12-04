use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU16,
    str::FromStr,
};

use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Isolation, Name, PublishedPort, Resources, Runtime, SELECTOR, SecretBindings,
    VolumeMount, VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest, bundle,
    error::{Error, Result},
    is_default,
    ledger::Binding,
    mounts::{Access, validate_disjoint},
    private_network::{Attachment, tcp_ports},
    restart::Policy,
    template, validate_secret_bindings,
};

pub const MAX_ARGS: usize = 128;

pub const MAX_ARG_BYTES: usize = 4096;

pub const MAX_ENVIRONMENT: usize = 128;

pub const MAX_ENVIRONMENT_NAME_BYTES: usize = 128;

pub const MAX_ENVIRONMENT_VALUE_BYTES: usize = 4096;

pub(crate) const MAX_IMAGE_REFERENCE_BYTES: usize = 4096;

pub fn validate_process_input(
    argv: &[String],
    environment: &BTreeMap<String, String>,
) -> Result<()> {
    if argv.len() > MAX_ARGS
        || argv
            .iter()
            .any(|value| value.len() > MAX_ARG_BYTES || value.contains('\0'))
        || environment.len() > MAX_ENVIRONMENT
        || environment.iter().any(|(key, value)| {
            key.is_empty()
                || key.len() > MAX_ENVIRONMENT_NAME_BYTES
                || key.contains(['=', '\0'])
                || value.len() > MAX_ENVIRONMENT_VALUE_BYTES
                || value.contains('\0')
        })
    {
        return Err(Error::invalid(
            "invalid application arguments or environment",
        ));
    }
    Ok(())
}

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
            return Err(Error::invalid(
                "a children budget needs max between 1 and 256, vcpus, memory, and at least one image or template",
            ));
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
                    || image.len() > MAX_IMAGE_REFERENCE_BYTES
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

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_signal: Option<capsid_protocol::StopSignal>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<capsid_protocol::ReadinessProbe>,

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

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildBudget>,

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
            secret_environment: SecretBindings::new(),
            working_directory: None,
            user: None,
            stop_signal: None,
            readiness: None,
            restart: Policy::default(),
            lifetime_ms: None,
            workspaces: Vec::new(),
            mounts: Vec::new(),
            bundles: Vec::new(),
            published_ports: Vec::new(),
            private_network: None,
            egress: EgressPolicy::default(),
            ledgers: Vec::new(),
            children: None,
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

    pub fn validate(&self) -> Result<()> {
        self.runtime.validate_isolation(self.isolation)?;
        self.source.validate(self.runtime)?;
        if let Some(attachment) = &self.private_network {
            attachment.validate()?;
        }

        validate_secret_bindings(&self.secret_environment, &self.environment)?;
        validate_lifetime(self.lifetime_ms)?;
        Binding::validate_all(&self.ledgers)?;
        if let Some(budget) = &self.children {
            budget.validate()?;
        }

        if let Some(probe) = &self.readiness {
            probe.validate()?;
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
        tcp_ports(&self.published_ports, self.private_network.as_ref())?;
        self.resources.validate()?;
        validate_process_input(&self.argv, &self.environment)?;
        if self
            .entrypoint
            .as_ref()
            .is_some_and(|value| value.len() > MAX_ARG_BYTES || value.contains('\0'))
        {
            return Err(Error::invalid("invalid entrypoint override"));
        }

        capsid_protocol::ExecOverrides {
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
    pub fn validate(&self) -> Result<()> {
        self.launch.restart.validate(self.auto_remove)?;
        self.launch.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceSpec {
    pub name: Name,

    pub image: capsid_protocol::ContentDigest,

    pub argv: Vec<String>,

    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,

    #[serde(default)]
    pub process: capsid_protocol::ProcessSettings,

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

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildBudget>,

    pub resources: Resources,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "is_default")]
    pub isolation: Isolation,
}

impl InstanceSpec {
    pub fn validate(&self) -> Result<()> {
        self.resources.validate()?;
        validate_process_input(&self.argv, &self.environment)?;
        validate_secret_bindings(&self.secret_environment, &self.environment)?;
        self.process.validate()?;
        self.restart.validate(self.auto_remove)?;
        validate_lifetime(self.lifetime_ms)?;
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

    pub fn has_exclusive_storage(&self) -> bool {
        exclusive_storage(
            self.mounts.len(),
            self.workspaces.iter().map(|mount| mount.access),
        )
    }

    pub fn tcp_ports(&self) -> Result<BTreeSet<NonZeroU16>> {
        tcp_ports(&self.published_ports, self.private_network.as_ref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedCreation {
    pub run: RunSpec,

    pub manifest: capsid_protocol::ContentDigest,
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
