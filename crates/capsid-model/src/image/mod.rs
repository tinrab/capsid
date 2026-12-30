pub mod build;
pub mod request;
pub mod steps;
pub mod version;

use std::collections::BTreeMap;

use capsid_core::units::MIB;
use capsid_protocol::{ContentDigest, image::ImageDefaults};
use serde::{Deserialize, Serialize};

use crate::{InstanceSpec, Runtime, script::HOST_IMAGE};

// The image `capsid build` runs.
pub const BUILD_IMAGE: &str = "capsid-buildkit";

// An image that comes from the daemon's guest assets, stored on first use. Its
// name is reserved: no import, pull, or commit may take it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AssetImage {
    ScriptHost,

    Build,
}

impl AssetImage {
    pub fn named(name: &str) -> Option<Self> {
        [Self::ScriptHost, Self::Build]
            .into_iter()
            .find(|image| image.name() == name)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::ScriptHost => HOST_IMAGE,
            Self::Build => BUILD_IMAGE,
        }
    }

    // What needs the image, for an error that names it.
    pub fn user(self) -> &'static str {
        match self {
            Self::ScriptHost => "script hosts",
            Self::Build => "capsid build",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectSpec {
    pub digest: ContentDigest,

    pub bytes: u64,
}

// A layer as its blob has it, and what is inside.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageLayer"))]
pub struct Layer {
    pub blob: ObjectSpec,

    // The digest of its uncompressed tar, which the configuration names.
    pub diff_id: ContentDigest,

    // The size of that tar.
    pub expanded_bytes: u64,

    pub files: u64,
}

// An image in the form that a runtime starts from.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeImage {
    pub image: ContentDigest,

    pub runtime: Runtime,
}

impl RuntimeImage {
    pub fn of(spec: &InstanceSpec) -> Self {
        Self {
            image: spec.image.clone(),
            runtime: spec.runtime,
        }
    }
}

// An image whose blobs the controller read and checked. Its ID is the digest of
// its manifest, which is also what a registry calls it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Image {
    pub manifest: ObjectSpec,

    pub configuration: ObjectSpec,

    // From the bottom up.
    pub layers: Vec<Layer>,

    pub defaults: ImageDefaults,
}

impl Image {
    pub fn id(&self) -> &ContentDigest {
        &self.manifest.digest
    }

    // Every blob once, since two layers may be the same.
    pub fn blobs(&self) -> Vec<ObjectSpec> {
        let blobs = [&self.manifest, &self.configuration]
            .into_iter()
            .chain(self.layers.iter().map(|layer| &layer.blob));
        let distinct: BTreeMap<_, _> = blobs.map(|blob| (&blob.digest, blob)).collect();
        distinct.into_values().cloned().collect()
    }

    pub fn stored_bytes(&self) -> u64 {
        self.blobs().iter().map(|blob| blob.bytes).sum()
    }

    pub fn expanded_bytes(&self) -> u64 {
        self.layers.iter().map(|layer| layer.expanded_bytes).sum()
    }

    pub fn files(&self) -> u64 {
        self.layers.iter().map(|layer| layer.files).sum()
    }

    // What a worker keeps for the image: its blobs, and what it makes of them.
    pub fn worker_mib(&self) -> u64 {
        (self.stored_bytes() + self.expanded_bytes()).div_ceil(MIB)
    }
}
