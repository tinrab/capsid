use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::{Component, Path},
};

use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{Error, Result, Validate};

pub const RELEASE_FILE: &str = "release.json";

pub const RELEASE_SCHEMA: u32 = 1;

pub const ARCHITECTURE: &str = "x86_64";

// The files every release has, relative to its directory.
pub const CAPSID: &str = "bin/capsid";

pub const FIRECRACKER: &str = "bin/firecracker";

pub const JAILER: &str = "bin/jailer";

pub const GUEST_ASSETS: &str = "guest/builder.json";

const REQUIRED: [&str; 4] = [CAPSID, FIRECRACKER, JAILER, GUEST_ASSETS];

// The formats a release reads and writes, on disk and between processes.
// Two releases whose formats are equal can run the same cluster's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Formats {
    pub api: u32,

    pub cluster_protocol: u32,

    pub store_schema: u32,

    pub raft_log: u32,

    pub state_record: u32,

    pub checkpoint: u32,

    pub snapshot: u32,

    pub artifact_cache: u32,

    pub preparation_storage: u32,

    pub preparation_guard: u32,

    pub disk_record: u32,

    pub segment_log: u32,

    pub durable_storage: u32,

    pub guest_protocol: u32,

    pub builder_protocol: u32,

    pub peer_network: u32,

    pub host_record: u32,

    pub prepared_image: u32,

    pub container_image: u32,

    pub workspace_journal: u32,

    pub peer_identity: u32,

    pub peer_memory: u32,
}

// The formats of a release by name, as another release reads them: it may
// know more or fewer of them.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct NamedFormats(BTreeMap<String, u32>);

// What one release reads of another's `release.json`.
// no-slop-allow: require-deny-unknown-fields -- another release writes it, and may say more
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct OtherRelease {
    pub version: String,

    pub formats: NamedFormats,
}

// A format whose value differs between two releases, or that one lacks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatChange {
    pub name: String,

    pub from: Option<u32>,

    pub to: Option<u32>,
}

impl fmt::Display for FormatChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let show = |value: Option<u32>| value.map_or_else(|| "none".to_owned(), |v| v.to_string());
        write!(
            formatter,
            "{} from {} to {}",
            self.name,
            show(self.from),
            show(self.to)
        )
    }
}

impl NamedFormats {
    // The formats that change from these to `next`.
    pub fn changes(&self, next: &Formats) -> Vec<FormatChange> {
        let next: BTreeMap<&str, u32> = next.named().into_iter().collect();
        let names: BTreeSet<&str> = self
            .0
            .keys()
            .map(String::as_str)
            .chain(next.keys().copied())
            .collect();
        names
            .into_iter()
            .map(|name| FormatChange {
                name: name.to_owned(),
                from: self.0.get(name).copied(),
                to: next.get(name).copied(),
            })
            .filter(|change| change.from != change.to)
            .collect()
    }
}

impl Formats {
    fn named(&self) -> [(&'static str, u32); 22] {
        [
            ("api", self.api),
            ("cluster_protocol", self.cluster_protocol),
            ("store_schema", self.store_schema),
            ("raft_log", self.raft_log),
            ("state_record", self.state_record),
            ("checkpoint", self.checkpoint),
            ("snapshot", self.snapshot),
            ("artifact_cache", self.artifact_cache),
            ("preparation_storage", self.preparation_storage),
            ("preparation_guard", self.preparation_guard),
            ("disk_record", self.disk_record),
            ("segment_log", self.segment_log),
            ("durable_storage", self.durable_storage),
            ("guest_protocol", self.guest_protocol),
            ("builder_protocol", self.builder_protocol),
            ("peer_network", self.peer_network),
            ("host_record", self.host_record),
            ("prepared_image", self.prepared_image),
            ("container_image", self.container_image),
            ("workspace_journal", self.workspace_journal),
            ("peer_identity", self.peer_identity),
            ("peer_memory", self.peer_memory),
        ]
    }
}

// One file of a release.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseFile {
    pub digest: ContentDigest,

    pub size_bytes: u64,

    pub executable: bool,
}

// `release.json`: what a release holds, by path relative to its directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub schema_version: u32,

    pub version: String,

    pub architecture: String,

    pub formats: Formats,

    pub files: BTreeMap<String, ReleaseFile>,
}

impl Release {
    pub fn archive_name(version: &str) -> String {
        format!("capsid-{version}-{ARCHITECTURE}-linux.tar.zst")
    }
}

impl Validate for Release {
    fn validate(&self) -> Result<()> {
        if self.schema_version != RELEASE_SCHEMA {
            return Err(Error::invalid(format!(
                "release schema {} is not {RELEASE_SCHEMA}",
                self.schema_version
            )));
        }

        if self.architecture != ARCHITECTURE {
            return Err(Error::invalid(format!(
                "the release is for {}, not {ARCHITECTURE}",
                self.architecture
            )));
        }

        // It names a directory, so it can't be `..` or hidden.
        let usable = self
            .version
            .starts_with(|first: char| first.is_ascii_alphanumeric())
            && self
                .version
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b".-+".contains(&byte));
        if !usable {
            return Err(Error::invalid(format!(
                "release version {:?} is not a version",
                self.version
            )));
        }

        for path in self.files.keys() {
            if !is_relative_file(path) {
                return Err(Error::invalid(format!(
                    "release file {path:?} is not a path inside the release"
                )));
            }
        }

        if let Some(missing) = REQUIRED
            .iter()
            .find(|path| !self.files.contains_key(**path))
        {
            return Err(Error::invalid(format!("the release has no {missing}")));
        }
        Ok(())
    }
}

// A plain relative path with no `.`, `..`, or empty components, and not
// `release.json` itself, which names the others.
fn is_relative_file(path: &str) -> bool {
    path != RELEASE_FILE
        && !path.is_empty()
        && !path.ends_with('/')
        && !path.contains("//")
        && Path::new(path)
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

#[cfg(test)]
mod tests;
