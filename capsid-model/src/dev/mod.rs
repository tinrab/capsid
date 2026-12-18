use std::{collections::BTreeMap, path::Path};

use capsid_core::units::{HOUR_MS, KIB, MINUTE_MS};
use capsid_protocol::{ContentDigest, MAX_ENVIRONMENT};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Name, Result, Runtime, Validate,
    image::steps::{MAX_STEPS, Step, Steps},
    workload::Spec,
};

pub const FILE: &str = "capsid.toml";

pub const LOCK: &str = "capsid.lock";

pub const MAX_FILE_BYTES: u64 = 64 * KIB;

pub const MAX_LOCK_BYTES: u64 = 4 * 1024 * KIB;

pub const MAX_PACKAGES: usize = 256;

pub const MAX_CACHES: usize = 8;

pub const MAX_SERVICES: usize = 16;

pub const MAX_FORWARDS: usize = 16;

pub const MAX_EXCLUDES: usize = 256;

// The nixpkgs a file that names packages without a revision gets.
pub const DEFAULT_NIXPKGS: &str = "nixos-25.11";

pub const DEFAULT_WORKING_DIRECTORY: &str = "/work";

pub const DEFAULT_IDLE_STOP_MS: u64 = 2 * HOUR_MS;

// The service of an instance that runs the environment, with `/work`.
pub const BOX: &str = "box";

const DEFAULT_VCPUS: u8 = 2;

const DEFAULT_MEMORY_MIB: u32 = 4096;

const DEFAULT_WRITABLE_MIB: u32 = 16 * 1024;

// `capsid.toml`: what a repository's code needs to run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub environment: Environment,

    #[serde(default, skip_serializing_if = "is_empty_sync")]
    pub sync: Sync,

    // Service manifests without `name` and `kind`, by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub services: BTreeMap<Name, toml::Table>,

    #[serde(default)]
    pub dev: Dev,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

    #[serde(default = "default_working_directory")]
    pub working_directory: String,

    // Firecracker, or gVisor for a run with a GPU, when not set.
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
#[serde(deny_unknown_fields)]
pub struct Cache {
    pub url: String,

    // `NAME:BASE64`, the cache's Ed25519 public key.
    pub key: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    // gitignore patterns, beside `.gitignore`'s, of what stays on the laptop.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dev {
    // The project that builds and shares the environment; the current one
    // when not set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    // Ports of the box that `capsid dev forward` forwards.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forward: Vec<u16>,

    // A box with no exec, shell, or SSH session this long stops.
    #[serde(default = "default_idle_stop_ms")]
    pub idle_stop_ms: u64,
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

impl Default for Dev {
    fn default() -> Self {
        Self {
            project: None,
            forward: Vec::new(),
            idle_stop_ms: DEFAULT_IDLE_STOP_MS,
        }
    }
}

impl File {
    // Parses the text of `path`; an error names the file, and the line where
    // the TOML is wrong.
    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        let file: Self = toml::from_str(text).map_err(|error| {
            Error::invalid(format!(
                "{}: {}",
                path.display(),
                error.to_string().trim_end()
            ))
        })?;
        file.validate()
            .map_err(|error| Error::invalid(format!("{}: {error}", path.display())))?;
        Ok(file)
    }

    // A service's manifest, as `capsid deploy` takes it.
    pub fn service(&self, name: &Name) -> Result<Spec> {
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

        table.insert("name".to_owned(), name.to_string().into());
        table.insert("kind".to_owned(), "service".into());
        let spec: Spec = toml::Value::Table(table)
            .try_into()
            .map_err(|error| Error::invalid(format!("services.{name}: {error}")))?;
        spec.validate()
            .map_err(|error| Error::invalid(format!("services.{name}: {error}")))?;
        Ok(spec)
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
        let environment = &self.environment;
        if environment.image.trim().is_empty() {
            return Err(Error::invalid("environment.image names the base image"));
        }

        if environment.packages.len() > MAX_PACKAGES {
            return Err(Error::invalid(format!(
                "environment.packages takes at most {MAX_PACKAGES} packages"
            )));
        }

        for package in &environment.packages {
            let valid = !package.is_empty()
                && package.split('.').all(|part| {
                    !part.is_empty()
                        && part
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '\''))
                });
            if !valid {
                return Err(Error::invalid(format!(
                    "package {package:?} is not an attribute path of nixpkgs, such as python313Packages.numpy"
                )));
            }
        }

        let nix = &environment.nix;
        if nix.nixpkgs.is_empty()
            || !nix
                .nixpkgs
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/'))
        {
            return Err(Error::invalid(
                "environment.nix.nixpkgs is a branch, a tag, or a commit of NixOS/nixpkgs",
            ));
        }

        if nix.caches.len() > MAX_CACHES {
            return Err(Error::invalid(format!(
                "environment.nix.caches takes at most {MAX_CACHES} caches"
            )));
        }

        for cache in &nix.caches {
            if !cache.url.starts_with("https://") && !cache.url.starts_with("http://") {
                return Err(Error::invalid(format!(
                    "cache {} is not an HTTP URL",
                    cache.url
                )));
            }

            if !cache
                .key
                .split_once(':')
                .is_some_and(|(name, key)| !name.is_empty() && !key.is_empty())
            {
                return Err(Error::invalid(format!(
                    "the key of cache {} is NAME:BASE64",
                    cache.url
                )));
            }
        }

        if environment.steps.len() > MAX_STEPS {
            return Err(Error::invalid(format!(
                "environment.steps takes at most {MAX_STEPS} steps"
            )));
        }

        Steps {
            steps: environment.steps.clone(),
        }
        .validate()?;
        if environment.variables.len() > MAX_ENVIRONMENT {
            return Err(Error::invalid(format!(
                "environment.variables takes at most {MAX_ENVIRONMENT} variables"
            )));
        }

        for name in environment.variables.keys() {
            let valid = name.chars().next().is_some_and(|c| !c.is_ascii_digit())
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !valid {
                return Err(Error::invalid(format!(
                    "variable {name:?} is not an environment variable's name"
                )));
            }
        }

        if !environment.working_directory.starts_with('/')
            || environment.working_directory == "/"
            || environment
                .working_directory
                .split('/')
                .any(|part| part == "..")
        {
            return Err(Error::invalid(
                "environment.working_directory is an absolute path below /",
            ));
        }

        if environment.vcpus == 0 || environment.memory_mib == 0 || environment.writable_mib == 0 {
            return Err(Error::invalid(
                "environment's vcpus, memory_mib, and writable_mib are positive",
            ));
        }

        if self.sync.exclude.len() > MAX_EXCLUDES {
            return Err(Error::invalid(format!(
                "sync.exclude takes at most {MAX_EXCLUDES} patterns"
            )));
        }

        if self.services.len() > MAX_SERVICES {
            return Err(Error::invalid(format!(
                "a file declares at most {MAX_SERVICES} services"
            )));
        }

        for name in self.services.keys() {
            if name.as_str() == BOX {
                return Err(Error::invalid(format!(
                    "services.{BOX} is the environment's own box"
                )));
            }

            self.service(name)?;
        }

        if self.dev.forward.len() > MAX_FORWARDS || self.dev.forward.contains(&0) {
            return Err(Error::invalid(format!(
                "dev.forward takes at most {MAX_FORWARDS} ports from 1 to 65535"
            )));
        }

        if self.dev.idle_stop_ms < MINUTE_MS {
            return Err(Error::invalid("dev.idle_stop_ms is at least a minute"));
        }
        Ok(())
    }
}

// `capsid.lock`: what `capsid dev lock` pinned of the file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lock {
    // `File::pinned` of the file the lock was written from.
    pub file: ContentDigest,

    pub image: LockedImage,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nix: Option<LockedNix>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LockedImage {
    pub reference: String,

    pub manifest: ContentDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(deny_unknown_fields)]
pub struct LockedPackage {
    pub attribute: String,

    pub path: String,
}

// A store path as a cache's signed `.narinfo` describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

    pub file_hash: String,

    pub file_size: u64,
}

impl Lock {
    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        toml::from_str(text).map_err(|error| {
            Error::invalid(format!(
                "{}: {}",
                path.display(),
                error.to_string().trim_end()
            ))
        })
    }

    pub fn write(&self) -> Result<String> {
        let body = toml::to_string(self)
            .map_err(|error| Error::internal(format!("writing the lock: {error}")))?;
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

fn is_empty_sync(sync: &Sync) -> bool {
    sync.exclude.is_empty()
}

fn default_working_directory() -> String {
    DEFAULT_WORKING_DIRECTORY.to_owned()
}

fn default_nixpkgs() -> String {
    DEFAULT_NIXPKGS.to_owned()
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

fn default_idle_stop_ms() -> u64 {
    DEFAULT_IDLE_STOP_MS
}

#[cfg(test)]
mod tests;
