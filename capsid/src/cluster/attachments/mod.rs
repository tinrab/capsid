pub(crate) mod direct;
pub(crate) mod worker;

use capsid_model::cluster::WorkerSession;
use serde::{Deserialize, Serialize};

use capsid_error::Error;

pub(crate) const PROTOCOL: &str = "capsid-worker-attachment-v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AttachmentPoll {
    pub(crate) session: WorkerSession,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Failure {
    pub(crate) busy: bool,
    pub(crate) message: String,
}

impl Failure {
    pub(crate) fn error(self) -> Error {
        if self.busy {
            Error::conflict(self.message)
        } else {
            Error::internal(self.message)
        }
    }
}
