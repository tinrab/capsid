use capsid_core::{
    named_enum,
    units::{KIB, MIB},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, ContentDigest,
    image::{ImageDefaults, ImageFailure},
};

pub const VERSION: u32 = 3;

pub const KERNEL_ARGUMENT: &str = "capsid.builder";

pub const BUNDLE_SCHEMA_VERSION: u32 = 12;

pub const PREPARER: &str = "capsid-builder-0.1.0/umoci-0.6.0/ext4-10";

pub const BLOCK_SIZE: u64 = 4 * KIB;

pub const MIN_OUTPUT_MIB: u64 = 32;

pub const MAX_OUTPUT_MIB: u64 = 8192;

pub const MAX_OUTPUT_BYTES: u64 = MAX_OUTPUT_MIB * MIB;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Resolution {
    pub version: u32,

    pub attempt: AttemptId,

    pub manifest: ContentDigest,

    pub defaults: ImageDefaults,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub version: u32,

    pub attempt: AttemptId,

    pub action: Action,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Action {
        Materialize = "materialize",
        Reuse = "reuse",
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    Materialized { output_bytes: u64, files: u64 },

    Reused,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub resolution: Resolution,

    pub outcome: Outcome,

    pub preparer: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FailureReport {
    pub version: u32,

    pub attempt: AttemptId,

    pub failure: ImageFailure,
}
