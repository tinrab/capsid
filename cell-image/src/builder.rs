//! Bounded builder control messages and the pinned materialization recipe.

use serde::{Deserialize, Serialize};

use crate::{ContentDigest, ImageDefaults};

/// Wire and result schema understood by the current builder guest.
pub const BUILDER_PROTOCOL_VERSION: u32 = 2;
/// Builder control port, separate from the application agent.
pub const BUILDER_PORT: u32 = 1025;
/// Materialization recipe, changed whenever output semantics change.
pub const PREPARER: &str = "cell-builder-0.1.0/umoci-0.6.0/ext4-9";
/// Trusted bundle metadata schema, including its materialization recipe identity.
pub const BUNDLE_SCHEMA_VERSION: u32 = 10;
/// Smallest published application filesystem.
pub const MIN_OUTPUT_MIB: u64 = 32;
/// Maximum application output allocation. Browser and agent images often
/// expand to a few GiB.
pub const MAX_OUTPUT_MIB: u64 = 8192;
/// Largest OCI archive a preparation accepts.
pub const MAX_SOURCE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Largest single cached object: a source archive or a prepared filesystem.
pub const MAX_OBJECT_BYTES: u64 = MAX_OUTPUT_MIB * 1024 * 1024;
/// Ext4 block size used by this recipe.
pub const BLOCK_SIZE: u64 = 4096;

/// Verified source selection, sent before unpacking application layers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderResolution {
    /// Builder protocol version.
    pub schema_version: u32,
    /// Attempt that owns the connected VM.
    pub attempt: String,
    /// Selected OCI manifest identity.
    pub manifest: ContentDigest,
    /// Process defaults from the verified image configuration.
    pub defaults: ImageDefaults,
}

/// Host decision after reserving the canonical conversion identity.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderDecision {
    /// Builder protocol version.
    pub schema_version: u32,
    /// Expected VM attempt.
    pub attempt: String,
    /// Whether output materialization is needed.
    pub action: BuilderAction,
}

/// Exactly one decision for a validated image.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuilderAction {
    /// Apply layers and format the assigned output device.
    Materialize,
    /// The host has a verified prepared result; leave the output device untouched.
    Reuse,
}

/// Outcome committed by the builder before guest shutdown.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BuildOutcome {
    /// A complete filesystem occupies the first output_bytes of the device.
    Materialized {
        /// Filesystem size, checked by the host after VMM termination.
        output_bytes: u64,
        /// Number of materialized entries.
        files: u64,
    },
    /// Source validation completed without unpacking or formatting.
    Reused,
}

/// Bounded serial result. Host publication still requires confirmed VM exit.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderResult {
    /// Same immutable source selection used for the control handshake.
    pub resolution: BuilderResolution,
    /// Materialization or validated reuse.
    pub outcome: BuildOutcome,
    /// Recipe used by the guest.
    pub preparer: String,
}

/// A typed failure report, printed on the serial console as `CELL_BUILDER_FAILURE:`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuilderFailure {
    /// Failure-report schema, independent of the successful control handshake.
    pub schema_version: u32,
    /// Attempt whose guest emitted this report.
    pub attempt: String,
    /// Bounded typed diagnostic.
    pub failure: crate::failure::ImageFailure,
}
