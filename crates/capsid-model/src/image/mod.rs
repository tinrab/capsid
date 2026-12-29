pub mod prune;
pub mod pull;
pub mod steps;

use capsid_core::{is_default, named_enum};
use capsid_protocol::{
    ContentDigest, VERSION as GUEST_PROTOCOL,
    builder::{BLOCK_SIZE, MAX_OUTPUT_MIB, MIN_OUTPUT_MIB, PREPARER, VERSION as BUILDER_VERSION},
    image::{FailureCategory, ImageDefaults},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, PreparationId, ProjectId, RegistryReference, RequestId, Result, Runtime,
    project::Share, script::HOST_IMAGE, versions, worker::CleanupState,
};

// The image `capsid build` runs, imported into the building project.
pub const BUILD_IMAGE: &str = "capsid-buildkit";

// An image that comes from the daemon's guest assets, imported into a project
// on first use. Its name is reserved: no import or commit may take it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssetImage {
    ScriptHost,

    Build,
}

impl AssetImage {
    pub fn reserves(name: &str) -> bool {
        [Self::ScriptHost, Self::Build]
            .iter()
            .any(|image| image.name() == name)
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct ConversionKey(ContentDigest);

impl ConversionKey {
    pub fn create(manifest: &ContentDigest, assets: &str) -> Result<Self> {
        let recipe = serde_json::json!({
            "manifest":manifest,"assets":assets,"platform":"linux/amd64",
            "preparer":PREPARER,"builder_protocol":BUILDER_VERSION,
            "guest_protocol":GUEST_PROTOCOL,"prepared_schema":versions::PREPARED_IMAGE,
            "block_size":BLOCK_SIZE,"min_output_mib":MIN_OUTPUT_MIB,"max_output_mib":MAX_OUTPUT_MIB
        });
        Ok(Self(ContentDigest::of(&serde_json::to_vec(&recipe)?)))
    }

    pub fn hex(&self) -> &str {
        self.0.hex()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImportRequest {
    pub request_id: RequestId,

    pub archive: ContentDigest,

    pub name: String,

    pub reference: Option<String>,

    // The manifest a registry pull pinned; the builder must resolve the
    // archive to it before its output is cached under that manifest.
    pub manifest: Option<ContentDigest>,

    #[serde(default)]
    pub runtime: Runtime,
}

// Pushes the source archive of an image the project sees to a registry tag,
// with the project's login for that registry.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PushRequest {
    pub name: String,

    pub reference: RegistryReference,
}

// Shares an image name of the selected project with the projects below it or
// with every project, or makes it private again.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareRequest {
    pub name: String,

    pub share: Share,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BuildImageRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub runtime: Runtime,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PushReceipt {
    pub reference: RegistryReference,

    pub manifest: ContentDigest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PreparedRecord {
    pub id: ContentDigest,

    pub manifest: ContentDigest,

    pub defaults: ImageDefaults,

    // What a worker stores for the image: its disks, or its archive and the
    // files unpacked from it.
    pub stored_mib: u64,

    pub assets: String,

    pub conversion: Option<ConversionKey>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Stage {
        Allocating = "allocating",
        Starting = "starting",
        Formatting = "formatting",
        Validating = "validating",
        Resolved = "resolved",
        CacheHit = "cache_hit",
        Unpacking = "unpacking",
        Publishing = "publishing",
        Stopping = "stopping",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Queued,

    Preparing {
        stage: Stage,
    },

    Ready {
        image: Box<PreparedRecord>,

        cache_hit: bool,
    },

    Failed {
        reason: String,

        category: FailureCategory,
    },

    Unknown {
        reason: String,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Queued = "queued",
        Preparing = "preparing",
        Ready = "ready",
        Failed = "failed",
        Unknown = "unknown",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Queued => StateKind::Queued,
            Self::Preparing { .. } => StateKind::Preparing,
            Self::Ready { .. } => StateKind::Ready,
            Self::Failed { .. } => StateKind::Failed,
            Self::Unknown { .. } => StateKind::Unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ResolvedSource {
    pub manifest: ContentDigest,

    pub conversion: ConversionKey,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Preparation {
    pub id: PreparationId,

    pub attempt: AttemptId,

    // The project that first asked for the preparation; queued builds start
    // in turns by it. A registry preparation serves every project that pulls
    // the same image.
    pub project: ProjectId,

    pub request: ImportRequest,

    pub state: State,

    pub cleanup: CleanupState,

    pub resolution: Option<ResolvedSource>,

    pub availability: Availability,
}

// A finished image under a name, as every controller knows it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NamedImage {
    pub key: NameKey,

    pub share: Share,

    // What the preparation is found by when the same source comes again.
    pub cache_key: String,

    pub image: ContentDigest,

    pub preparation: Preparation,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NameKey {
    pub project: ProjectId,

    pub name: String,

    pub runtime: Runtime,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Availability {
        #[default]
        Available = "available",
        Evicted = "evicted",
    }
}

// no-slop-allow: require-deny-unknown-fields -- `#[serde(flatten)]` embeds it in the answer that names a host
#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CatalogEntry {
    // The project that holds the name.
    pub project: ProjectId,

    pub name: String,

    // Shared by a project above the caller's or with every project, rather
    // than the caller's project's own.
    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,

    pub preparation: Preparation,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ImageInspection {
    #[serde(flatten)]
    pub entry: CatalogEntry,

    pub source_reference: Option<String>,

    pub target_platform: String,

    pub platform: Option<String>,

    pub cache: ImageCacheInspection,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImageCacheInspection {
    pub source_archive: CachedSource,

    pub prepared: CachedPreparation,

    pub footprint: Option<CacheFootprint>,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum CachedSource {
    Present { bytes: u64 },

    Missing,

    Unavailable { reason: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum CachedPreparation {
    NoResult,

    Present { footprint: CacheFootprint },

    Missing,

    Unavailable { reason: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CacheFootprint {
    pub bytes: u64,

    pub charged_bytes: u64,

    pub objects: usize,
}
