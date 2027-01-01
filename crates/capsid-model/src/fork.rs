use capsid_core::{Category, is_default};
use serde::{Deserialize, Serialize};

use crate::{
    CheckpointId, InstanceId, Name, ProjectId, RequestId, access::Principal, placement::Rules,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ForkRequest {
    pub request_id: RequestId,

    // One fork for each name; all of them start, or none is left.
    pub names: Vec<Name>,

    // Where the forks may start; without rules of their own they start beside
    // their source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Rules>,

    // The private network the forks join with the source's whole attachment,
    // by name or ID; without one, they join the source's as callers only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,

    // The source's ledgers that the forks may append to as it does. They only
    // read the others, since a copy that believes it holds a claim would take
    // it from its source.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub append_ledgers: Vec<Name>,

    // A single fork of a checkpoint that finds no room keeps a place in line,
    // and idle sandboxes may sleep for it, while its request is repeated. One
    // that fails is kept.
    #[serde(default, skip_serializing_if = "is_default")]
    pub queued: bool,
}

impl ForkRequest {
    // The request that creates the fork called `name`.
    pub fn creation(&self, name: &Name) -> RequestId {
        RequestId::derived(self.request_id, &format!("fork/{name}"))
    }
}

// New sandboxes that start where a checkpoint was taken, or where a sandbox is
// now; the sandbox itself is left as it is. The request's ID is the fork's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Fork {
    pub request: ForkRequest,

    // The checkpoint or the sandbox as the request named it.
    pub target: String,

    pub project: ProjectId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    // The sandbox that is captured for the fork, in a checkpoint that goes when
    // the fork is over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<InstanceId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CheckpointId>,

    // In the order of the names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instances: Vec<InstanceId>,

    pub state: State,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ForkState"))]
pub enum State {
    // The sandbox wakes if it sleeps, and is captured.
    Capturing,

    Starting,

    Started,

    // One of the forks failed, and the others are removed.
    Undoing { category: Category, reason: String },

    Failed { category: Category, reason: String },
}

impl State {
    pub fn finished(&self) -> bool {
        matches!(self, Self::Started | Self::Failed { .. })
    }
}
