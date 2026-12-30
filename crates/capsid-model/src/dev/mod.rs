use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    path::Path,
};

use capsid_core::{
    is_default,
    units::{KIB, MIB, MIB_PER_GIB, MINUTE_MS},
};
use capsid_protocol::{ContentDigest, path::is_guest_target, validate_process_input};
use serde::{Deserialize, Serialize};

use crate::{
    Egress, Error, Name, Result, Runtime, Validate, checkpoint,
    egress::{Allowed, SecretHost},
    image::{
        build,
        steps::{Step, validate_steps},
    },
    private_network::{Import, MAX_IMPORTS},
    secrets::{SecretBindings, validate_secret_bindings},
    spec::validate_sleep_after,
    standby::Standby,
    valid::parse_file,
    web_url::{HTTP_OR_HTTPS, web_url},
    workload::Spec,
};

pub const FILE: &str = "capsid.toml";

pub const LOCK: &str = "capsid.lock";

pub const MAX_FILE_BYTES: u64 = 64 * KIB;

pub const MAX_LOCK_BYTES: u64 = 4 * MIB;

const MAX_PACKAGES: usize = 256;

const MAX_CACHES: usize = 8;

const MAX_SERVICES: usize = 16;

const MAX_FORWARDS: usize = 16;

const MAX_EXCLUDES: usize = 256;

const MAX_PREBUILD: usize = 32;

// The nixpkgs a file that names packages without a revision gets.
const DEFAULT_NIXPKGS: &str = "nixos-25.11";

const DEFAULT_WORKING_DIRECTORY: &str = "/work";

// The service of an instance that runs the environment, with `/work`.
pub const BOX: &str = "box";

const SLEEP_AFTER: &str = "sleep_after_ms";

const DEFAULT_SLEEP_AFTER_MS: u64 = 30 * MINUTE_MS;

// How a file turns sleep off, for the instance or for one service.
const NEVER_SLEEP: u64 = 0;

const DEFAULT_VCPUS: u8 = 2;

const DEFAULT_MEMORY_MIB: u32 = 4096;

const DEFAULT_WRITABLE_MIB: u32 = 16 * MIB_PER_GIB;

// `capsid.toml`: what a repository's code needs to run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct File {
    pub environment: Environment,

    #[serde(default, skip_serializing_if = "is_default")]
    pub sync: Sync,

    // Service manifests without `name` and `kind`, by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "BTreeMap<String, serde_json::Map<String, serde_json::Value>>")
    )]
    pub services: BTreeMap<Name, toml::Table>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub dev: Dev,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Environment {
    pub name: Name,

    // A registry reference, or an image name the project sees.
    pub image: String,

    // Attribute paths of nixpkgs for x86_64-linux, such as `blender`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packages: Vec<String>,

    #[serde(default)]
    pub nix: Nix,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<Step>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub variables: BTreeMap<String, String>,

    // Variables from secrets of the instance's project or one above that
    // shares them, for the box and runs; a step names its own.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: SecretBindings,

    // Hosts at which requests from the box and runs get a secret that stays
    // outside, as with `--secret-host`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub secrets_at: BTreeSet<SecretHost>,

    #[serde(default = "default_working_directory")]
    pub working_directory: String,

    // The usual one when not set, as for `capsid run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<Runtime>,

    #[serde(default = "default_vcpus")]
    pub vcpus: u8,

    #[serde(default = "default_memory_mib")]
    pub memory_mib: u32,

    #[serde(default = "default_writable_mib")]
    pub writable_mib: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Nix {
    // A branch, a tag, or a commit of github:NixOS/nixpkgs.
    #[serde(default = "default_nixpkgs")]
    pub nixpkgs: String,

    #[serde(default)]
    pub allow_unfree: bool,

    // Tried in order, before cache.nixos.org.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caches: Vec<Cache>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Cache {
    pub url: String,

    // `NAME:BASE64`, the cache's Ed25519 public key.
    pub key: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Sync {
    // gitignore patterns, beside `.gitignore`'s, of what stays on the laptop.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Dev {
    // Ports of the box that `capsid dev forward` forwards.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forward: Vec<NonZeroU16>,

    // Shell commands the box runs in its working directory after its first
    // copy of the tree, which `capsid dev prebuild` saves the box after.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prebuild: Vec<String>,

    // Services that networks above share, which the instance's network
    // imports, and the box and the services allow.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub import: Vec<Import>,

    // How long the box, and each service that says nothing itself, stays idle
    // before it sleeps; 0 for never.
    #[serde(default = "default_sleep_after_ms")]
    pub sleep_after_ms: u64,

    // The same for their standby.
    #[serde(default, skip_serializing_if = "is_default")]
    pub standby: Standby,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_every_ms: Option<u64>,

    // The same for how their checkpoints are made.
    #[serde(default, skip_serializing_if = "is_default")]
    pub checkpoint: checkpoint::Settings,

    // The memory that the box has for sure; a service sets its own under its
    // `resources`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_reserve_mib: Option<u32>,
}

impl Default for Dev {
    fn default() -> Self {
        Self {
            forward: Vec::new(),
            prebuild: Vec::new(),
            import: Vec::new(),
            sleep_after_ms: default_sleep_after_ms(),
            standby: Standby::None,
            standby_every_ms: None,
            checkpoint: checkpoint::Settings::default(),
            memory_reserve_mib: None,
        }
    }
}

impl Dev {
    // Lets the one replica of `spec` sleep when idle; an error says why it
    // can't, and leaves `spec` as it is.
    pub fn let_sleep(&self, spec: &mut Spec) -> Result<()> {
        if self.sleep_after_ms == NEVER_SLEEP || spec.template.sleep_after_ms.is_some() {
            return Ok(());
        }

        let mut sleeping = spec.clone();
        sleeping.template.sleep_after_ms = Some(self.sleep_after_ms);
        sleeping.validate()?;
        *spec = sleeping;
        Ok(())
    }

    // Gives the one replica of `spec` a standby; an error says why it can't
    // have one, and leaves `spec` as it is.
    pub fn keep_standby(&self, spec: &mut Spec) -> Result<()> {
        if self.standby == Standby::None || spec.template.standby.is_some() {
            return Ok(());
        }

        let mut kept = spec.clone();
        kept.template.standby = Some(self.standby);
        kept.template.standby_every_ms = self.standby_every_ms;
        kept.validate()?;
        *spec = kept;
        Ok(())
    }

    // Sets how checkpoints of `spec` are made; an error says why it can't have
    // any, and leaves `spec` as it is.
    pub fn set_checkpoints(&self, spec: &mut Spec) -> Result<()> {
        if !is_default(&spec.template.launch.checkpoint) {
            return Ok(());
        }

        let mut set = spec.clone();
        set.template.launch.checkpoint = self.checkpoint;
        set.validate()?;
        *spec = set;
        Ok(())
    }
}

impl Default for Nix {
    fn default() -> Self {
        Self {
            nixpkgs: default_nixpkgs(),
            allow_unfree: false,
            caches: Vec::new(),
        }
    }
}

impl File {
    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        parse_file(path, text)
    }

    // Whether the file keeps a service awake with `sleep_after_ms = 0`.
    pub fn stays_awake(&self, name: &Name) -> bool {
        self.services
            .get(name)
            .and_then(|table| table.get(SLEEP_AFTER)?.as_integer())
            .is_some_and(|after| after == NEVER_SLEEP.cast_signed())
    }

    pub fn names_runtime(&self, name: &Name) -> bool {
        self.services
            .get(name)
            .is_some_and(|table| table.contains_key("runtime"))
    }

    // A service's manifest, as `capsid deploy` takes it, and how its image is
    // built.
    pub fn service(&self, name: &Name) -> Result<(Spec, Option<build::Spec>)> {
        let mut table = self
            .services
            .get(name)
            .ok_or_else(|| Error::not_found(format!("no service {name} in {FILE}")))?
            .clone();
        for field in ["name", "kind"] {
            if table.contains_key(field) {
                return Err(Error::invalid(format!(
                    "services.{name}: `{field}` comes from the table's name"
                )));
            }
        }

        if self.stays_awake(name) {
            table.remove(SLEEP_AFTER);
        }

        table.insert("name".to_owned(), name.to_string().into());
        table.insert("kind".to_owned(), "service".into());
        let invalid = || Error::invalid(format!("services.{name} is not valid"));
        let build = build::Spec::take(&mut table).map_err(|error| invalid().with_source(error))?;
        let spec: Spec = toml::Value::Table(table)
            .try_into()
            .map_err(|error| invalid().with_source(error))?;
        spec.validate()
            .map_err(|error| invalid().with_source(error))?;
        Ok((spec, build))
    }

    // What the lock pins from the file: when it changes, the lock is stale.
    // Steps, variables, resources, and services can change without a new
    // lock, since a step's key covers its own inputs.
    pub fn pinned(&self) -> ContentDigest {
        let environment = &self.environment;
        let canonical = serde_json::json!({
            "image": environment.image,
            "packages": environment.packages,
            "nixpkgs": environment.nix.nixpkgs,
            "allow_unfree": environment.nix.allow_unfree,
            "caches": environment
                .nix
                .caches
                .iter()
                .map(|cache| [&cache.url, &cache.key])
                .collect::<Vec<_>>(),
        });
        ContentDigest::of(canonical.to_string().as_bytes())
    }
}

impl Validate for File {
    fn validate(&self) -> Result<()> {
        self.environment.validate()?;
        self.sync.validate()?;
        self.dev.validate()?;
        if self.services.len() > MAX_SERVICES {
            return Err(Error::invalid(format!(
                "a file declares at most {MAX_SERVICES} services"
            )));
        }

        for name in self.services.keys() {
            if name == BOX {
                return Err(Error::invalid(format!(
                    "services.{BOX} is the environment's own box"
                )));
            }

            self.service(name)?;
        }

        for import in &self.dev.import {
            if self.services.contains_key(import.service.as_str()) {
                return Err(Error::invalid(format!(
                    "dev.import: the file's services already provide {}",
                    import.service
                )));
            }
        }
        Ok(())
    }
}

impl Environment {
    // What the box and the runs reach: the public internet, and the secrets at
    // their hosts.
    pub fn egress(&self) -> Egress {
        if self.secrets_at.is_empty() {
            return Egress::Public;
        }

        Egress::Allow(Allowed {
            public: true,
            hosts: BTreeSet::new(),
            secrets: self.secrets_at.clone(),
        })
    }
}

impl Validate for Environment {
    fn validate(&self) -> Result<()> {
        if self.image.trim().is_empty() {
            return Err(Error::invalid("environment.image names the base image"));
        }

        if self.packages.len() > MAX_PACKAGES {
            return Err(Error::invalid(format!(
                "environment.packages takes at most {MAX_PACKAGES} packages"
            )));
        }

        for package in &self.packages {
            if !is_attribute_path(package) {
                return Err(Error::invalid(format!(
                    "package {package:?} is not an attribute path of nixpkgs, such as python313Packages.numpy"
                )));
            }
        }

        self.nix.validate()?;
        validate_steps(&self.steps)?;
        validate_process_input(&[], &self.variables)?;
        validate_secret_bindings(&self.secrets, &self.variables)?;
        if let Egress::Allow(allowed) = self.egress() {
            allowed.validate()?;
        }

        for name in self.variables.keys() {
            let valid = name.chars().next().is_some_and(|c| !c.is_ascii_digit())
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !valid {
                return Err(Error::invalid(format!(
                    "variable {name:?} is not an environment variable's name"
                )));
            }
        }

        if !is_guest_target(&self.working_directory) {
            return Err(Error::invalid(
                "environment.working_directory is an absolute path below /",
            ));
        }

        if self.vcpus == 0 || self.memory_mib == 0 || self.writable_mib == 0 {
            return Err(Error::invalid(
                "environment's vcpus, memory_mib, and writable_mib are positive",
            ));
        }
        Ok(())
    }
}

fn is_attribute_path(package: &str) -> bool {
    package.split('.').all(|part| {
        !part.is_empty()
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '\''))
    })
}

impl Validate for Nix {
    fn validate(&self) -> Result<()> {
        if self.nixpkgs.is_empty()
            || !self
                .nixpkgs
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/'))
        {
            return Err(Error::invalid(
                "environment.nix.nixpkgs is a branch, a tag, or a commit of NixOS/nixpkgs",
            ));
        }

        if self.caches.len() > MAX_CACHES {
            return Err(Error::invalid(format!(
                "environment.nix.caches takes at most {MAX_CACHES} caches"
            )));
        }

        for cache in &self.caches {
            cache.validate()?;
        }
        Ok(())
    }
}

impl Validate for Cache {
    fn validate(&self) -> Result<()> {
        web_url("the URL of a cache", &self.url, HTTP_OR_HTTPS)?;
        if !self
            .key
            .split_once(':')
            .is_some_and(|(name, key)| !name.is_empty() && !key.is_empty())
        {
            return Err(Error::invalid(format!(
                "the key of cache {} is NAME:BASE64",
                self.url
            )));
        }
        Ok(())
    }
}

impl Validate for Sync {
    fn validate(&self) -> Result<()> {
        if self.exclude.len() > MAX_EXCLUDES {
            return Err(Error::invalid(format!(
                "sync.exclude takes at most {MAX_EXCLUDES} patterns"
            )));
        }
        Ok(())
    }
}

impl Validate for Dev {
    fn validate(&self) -> Result<()> {
        if self.sleep_after_ms != NEVER_SLEEP {
            validate_sleep_after(self.sleep_after_ms)?;
        }

        self.standby.check(self.standby_every_ms)?;
        if self.forward.len() > MAX_FORWARDS {
            return Err(Error::invalid(format!(
                "dev.forward takes at most {MAX_FORWARDS} ports"
            )));
        }

        if self.prebuild.len() > MAX_PREBUILD {
            return Err(Error::invalid(format!(
                "dev.prebuild takes at most {MAX_PREBUILD} commands"
            )));
        }

        if self.import.len() > MAX_IMPORTS {
            return Err(Error::invalid(format!(
                "dev.import takes at most {MAX_IMPORTS} services"
            )));
        }

        let mut services = BTreeSet::new();
        for import in &self.import {
            if !services.insert(import.service.as_str()) {
                return Err(Error::invalid(format!(
                    "dev.import names service {} twice",
                    import.service
                )));
            }
        }
        Ok(())
    }
}

// `capsid.lock`: what `capsid dev lock` pinned of the file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Lock {
    // `File::pinned` of the file the lock was written from.
    pub file: ContentDigest,

    pub image: LockedImage,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nix: Option<LockedNix>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LockedImage {
    pub reference: String,

    pub manifest: ContentDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LockedNix {
    // The commit of NixOS/nixpkgs the packages were evaluated at.
    pub commit: String,

    // In the file's order, which is the order of `PATH`.
    pub packages: Vec<LockedPackage>,

    // The closure, sorted by path.
    pub paths: Vec<LockedPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LockedPackage {
    pub attribute: String,

    pub path: String,
}

// A store path as a cache's signed `.narinfo` describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LockedPath {
    pub path: String,

    // `sha256:` and the NAR's SHA-256 in Nix's base 32.
    pub nar_hash: String,

    pub nar_size: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<String>,

    // The cache's base URL, and the compressed NAR below it.
    pub cache: String,

    pub url: String,

    pub compression: String,
}

impl Lock {
    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        parse_file(path, text)
    }

    pub fn write(&self) -> Result<String> {
        let body = toml::to_string(self)
            .map_err(|error| Error::internal("writing the lock").with_source(error))?;
        Ok(format!(
            "# Written by `capsid dev lock` from {FILE}; commit it with the file.\n\n{body}"
        ))
    }

    // Whether the lock was written from what `file` pins now.
    pub fn matches(&self, file: &File) -> bool {
        self.file == file.pinned() && self.nix.is_some() != file.environment.packages.is_empty()
    }

    // What the image of the Nix layer is keyed by: every path and its hash.
    pub fn closure(&self) -> Option<ContentDigest> {
        let nix = self.nix.as_ref()?;
        let paths: Vec<[&str; 2]> = nix
            .paths
            .iter()
            .map(|path| [path.path.as_str(), path.nar_hash.as_str()])
            .collect();
        Some(ContentDigest::of(
            serde_json::json!(paths).to_string().as_bytes(),
        ))
    }

    // `PATH` for the environment: each package's `bin`, in order, before the
    // image's own.
    pub fn path_prefix(&self) -> Vec<String> {
        self.nix
            .iter()
            .flat_map(|nix| &nix.packages)
            .map(|package| format!("{}/bin", package.path))
            .collect()
    }
}

impl Validate for Lock {
    fn validate(&self) -> Result<()> {
        let Some(nix) = &self.nix else {
            return Ok(());
        };
        let paths: BTreeSet<&str> = nix.paths.iter().map(|path| path.path.as_str()).collect();
        for package in &nix.packages {
            if !paths.contains(package.path.as_str()) {
                return Err(Error::invalid(format!(
                    "the locked paths miss {}, which package {} needs",
                    package.path, package.attribute
                )));
            }
        }
        Ok(())
    }
}

fn default_working_directory() -> String {
    DEFAULT_WORKING_DIRECTORY.to_owned()
}

fn default_nixpkgs() -> String {
    DEFAULT_NIXPKGS.to_owned()
}

fn default_sleep_after_ms() -> u64 {
    DEFAULT_SLEEP_AFTER_MS
}

fn default_vcpus() -> u8 {
    DEFAULT_VCPUS
}

fn default_memory_mib() -> u32 {
    DEFAULT_MEMORY_MIB
}

fn default_writable_mib() -> u32 {
    DEFAULT_WRITABLE_MIB
}

#[cfg(test)]
mod tests;
