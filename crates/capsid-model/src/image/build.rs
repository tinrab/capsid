use std::{collections::BTreeMap, fmt};

use capsid_core::{
    Category, is_default, named_enum, range,
    units::{DAY_MS, HOUR_MS, MINUTE_MS},
};
use capsid_protocol::{ContentDigest, secrets::SecretBinding};
use serde::{Deserialize, Serialize};

use super::version::{Tagged, validate_name};
use crate::{
    Egress, InstanceId, Name, ProjectId, RequestId, Resources, RunSpec, Runtime, Validate,
    access::Principal,
    error::{Error, Result},
    time::UnixMillis,
};

pub const DOCKERFILE: &str = "Dockerfile";

// The logins of the project's registries take more of a sandbox's files.
const MAX_SECRETS: usize = 8;

const MAX_ARGUMENTS: usize = 64;

// The contexts of an image's builds are versions of a dataset.
const CONTEXTS: &str = "build-src";

const CACHE: &str = "build-cache";

const KEY_DIGITS: usize = 12;

const DEFAULT_TIMEOUT_MS: u64 = HOUR_MS;

// The files that a build reads: a version of a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "BuildContext"))]
pub struct Context {
    pub dataset: Name,

    pub version: u32,
}

impl fmt::Display for Context {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.dataset, self.version)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Dockerfile {
    // Relative to the context, or to the bundle.
    pub path: String,

    // Holds a Dockerfile that isn't in the context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle: Option<ContentDigest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BuildRequest {
    pub request_id: RequestId,

    // The name that gets the image as its next version.
    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Context>,

    pub dockerfile: Dockerfile,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub arguments: BTreeMap<String, String>,

    // What `RUN --mount=type=secret,id=ID` reads, by its ID.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<String, SecretBinding>,

    // The private key that `RUN --mount=type=ssh` signs with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh: Option<SecretBinding>,

    // Builds with the same cache take turns. Those that name none share the
    // project's, or under gVisor, where a cache has the steps of one build, that
    // of the image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Name>,

    // The size of the cache's volume. A cache of another size is replaced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_size_mib: Option<u64>,

    // Runs every step again.
    #[serde(default, skip_serializing_if = "is_default")]
    pub no_cache: bool,

    // Looks up again where the tags of the base images lead.
    #[serde(default, skip_serializing_if = "is_default")]
    pub pull: bool,

    #[serde(default)]
    pub egress: Egress,

    // Where the build runs; the image runs anywhere.
    #[serde(default)]
    pub runtime: Runtime,

    pub resources: Resources,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl BuildRequest {
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS)
    }
}

impl Validate for BuildRequest {
    fn validate(&self) -> Result<()> {
        validate_name(&self.name)?;
        if !matches!(self.runtime, Runtime::Firecracker | Runtime::Gvisor) {
            return Err(Error::invalid(
                "a build runs in a Firecracker or gVisor sandbox",
            ));
        }

        if self.context.is_none() && self.dockerfile.bundle.is_none() {
            return Err(Error::invalid(
                "a build without a context brings its Dockerfile in a bundle",
            ));
        }

        range::check("the build's secrets", self.secrets.len(), 0..=MAX_SECRETS)?;
        range::check(
            "the build's arguments",
            self.arguments.len(),
            0..=MAX_ARGUMENTS,
        )?;
        range::check(
            "the build's time limit in milliseconds",
            self.timeout_ms(),
            MINUTE_MS..=DAY_MS,
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "BuildState"))]
pub enum State {
    Waiting {
        // For the cache, or for another build that uses it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },

    // Its run was made, and has a sandbox once a worker has room.
    Running,

    // The sandbox is done, and its image is checked and stored.
    Storing {
        since: UnixMillis,
    },

    Built {
        image: Tagged,
    },

    Failed {
        category: Category,

        reason: String,
    },

    Cancelled,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum StateKind {
        Waiting = "waiting",
        Running = "running",
        Storing = "storing",
        Built = "built",
        Failed = "failed",
        Cancelled = "cancelled",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Waiting { .. } => StateKind::Waiting,
            Self::Running => StateKind::Running,
            Self::Storing { .. } => StateKind::Storing,
            Self::Built { .. } => StateKind::Built,
            Self::Failed { .. } => StateKind::Failed,
            Self::Cancelled => StateKind::Cancelled,
        }
    }

    pub fn finished(&self) -> bool {
        matches!(
            self,
            Self::Built { .. } | Self::Failed { .. } | Self::Cancelled
        )
    }
}

// The build of a Dockerfile, which the leader runs in a sandbox of the project.
// The request's ID is the build's, and its record stays for a day.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Build {
    pub request: BuildRequest,

    pub project: ProjectId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub created_at: UnixMillis,

    // What starts the sandbox, as admission hooks left it.
    pub run: RunSpec,

    // The sandbox, whose logs are the build's output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

    // What the person who builds should know, such as why there is no cache.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,

    pub state: State,
}

impl Build {
    pub fn id(&self) -> RequestId {
        self.request.request_id
    }

    // The request that starts the sandbox.
    pub fn run_request(&self) -> RequestId {
        RequestId::derived(self.id(), "run")
    }

    // The volume or the dataset that keeps BuildKit's cache.
    pub fn cache_name(&self) -> Result<Name> {
        match &self.request.cache {
            Some(name) => Ok(format!("{CACHE}-{name}").parse()?),
            None if self.request.runtime == Runtime::Gvisor => {
                storage_name(CACHE, &self.request.name)
            }
            None => Ok(CACHE.parse()?),
        }
    }
}

// The dataset that gets the contexts of an image's builds.
pub fn contexts_name(image: &str) -> Result<Name> {
    storage_name(CONTEXTS, image)
}

// The name of an image may be too long for a dataset, or have other characters.
fn storage_name(prefix: &str, image: &str) -> Result<Name> {
    if let Ok(name) = format!("{prefix}-{image}").parse() {
        return Ok(name);
    }

    let digest = ContentDigest::of(image.as_bytes());
    Ok(format!("{prefix}-{}", &digest.hex()[..KEY_DIGITS]).parse()?)
}
