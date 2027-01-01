use capsid_cluster_protocol::{Call, Route};
use capsid_model::cluster::WorkerSession;
use serde::{Deserialize, Serialize};

use crate::{
    GuestCall, GuestReply,
    api::{ApiReply, ApiRequest},
};

// What a worker asks of the leader for one of its guests.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InSession<T> {
    pub session: WorkerSession,

    pub asked: T,
}

impl Call for InSession<GuestCall> {
    type Reply = GuestReply;

    fn route(&self) -> Route {
        Route::Guest
    }
}

impl Call for InSession<ApiRequest> {
    type Reply = ApiReply;

    fn route(&self) -> Route {
        Route::ProjectApi
    }
}
