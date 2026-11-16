use serde::{Deserialize, Serialize};

use crate::{ContentDigest, ImageDefaults};

pub const BUILDER_PROTOCOL_VERSION: u32 = 2;

pub const BUILDER_PORT: u32 = 1025;

pub const PREPARER: &str = "cell-builder-0.1.0/umoci-0.6.0/ext4-9";

pub const BUNDLE_SCHEMA_VERSION: u32 = 10;

pub const MIN_OUTPUT_MIB: u64 = 32;

pub const MAX_OUTPUT_MIB: u64 = 8192;

pub const MAX_SOURCE_BYTES: u64 = 4 * 1024 * 1024 * 1024;

pub const MAX_OBJECT_BYTES: u64 = MAX_OUTPUT_MIB * 1024 * 1024;

pub const BLOCK_SIZE: u64 = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderResolution {
    pub schema_version: u32,

    pub attempt: String,

    pub manifest: ContentDigest,

    pub defaults: ImageDefaults,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderDecision {
    pub schema_version: u32,

    pub attempt: String,

    pub action: BuilderAction,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuilderAction {
    Materialize,

    Reuse,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BuildOutcome {
    Materialized { output_bytes: u64, files: u64 },

    Reused,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderResult {
    pub resolution: BuilderResolution,

    pub outcome: BuildOutcome,

    pub preparer: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderFailure {
    pub schema_version: u32,

    pub attempt: String,

    pub failure: crate::failure::ImageFailure,
}
