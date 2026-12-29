use capsid_cluster_protocol::{Call, Route};
use capsid_model::cluster::WorkerSession;
use serde::{Deserialize, Serialize};

use crate::{GuestCall, GuestReply};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCallRequest {
    pub session: WorkerSession,

    pub call: GuestCall,
}

impl Call for GuestCallRequest {
    type Reply = GuestReply;

    fn route(&self) -> Route {
        Route::Guest
    }
}
