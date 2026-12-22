use std::{
    collections::BTreeMap,
    path::{Component, Path},
};

use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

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
}

// A format whose value differs between two releases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatChange {
    pub name: &'static str,

    pub from: u32,

    pub to: u32,
}

impl Formats {
    fn named(&self) -> [(&'static str, u32); 17] {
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
        ]
    }

    // The formats that change from these to `next`.
    pub fn changes(&self, next: &Self) -> Vec<FormatChange> {
        self.named()
            .into_iter()
            .zip(next.named())
            .filter(|((_, from), (_, to))| from != to)
            .map(|((name, from), (_, to))| FormatChange { name, from, to })
            .collect()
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

    pub fn validate(&self) -> Result<()> {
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

        let usable = !self.version.is_empty()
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
