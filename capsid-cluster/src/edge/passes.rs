use capsid_cluster_protocol::{Call, Route};
use capsid_model::{cluster::WorkerSession, edge::passes::Entered};
use serde::{Deserialize, Serialize};

// A ticket that a browser brought to an edge, on `host`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EnterRequest {
    pub session: WorkerSession,

    pub host: String,

    pub ticket: String,
}

impl Call for EnterRequest {
    type Reply = Option<Entered>;

    fn route(&self) -> Route {
        Route::EdgePass
    }
}
