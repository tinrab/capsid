use std::num::NonZeroU64;

use capsid_egress::grants::{self, Scope};
use capsid_model::{
    AttemptId, InstanceId, ProcessIdentity, cluster::WorkerSession, time::BootId,
    worker::CleanupState,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityRequest {
    pub version: u32,

    pub session: WorkerSession,

    pub action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Termination {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub host_boot_id: BootId,

    pub supervisor: Option<ProcessIdentity>,

    pub cleanup: CleanupState,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Launch {
        instance: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    },
    Account {
        request: grants::Request,
    },
    Credential {
        request: grants::CredentialRequest,
    },
    Terminated {
        owner: Scope,
        proof: Termination,
    },
}

// The controller route an authority request arrived on: a credential action
// must arrive on the credential route, and every other action on the grant route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityRoute {
    Grant,
    Credential,
}
