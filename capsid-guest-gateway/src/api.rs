use capsid_cluster_protocol::{Call, Route};
use capsid_core::units::{KIB, MIB, bytes_usize};
use capsid_model::{AttemptId, InstanceId, cluster::WorkerSession};
use serde::{Deserialize, Serialize};

// The largest request body a sandbox sends to the project API, which is the
// API's own limit.
pub(crate) const MAX_API_REQUEST_BYTES: usize = bytes_usize(64 * KIB);

// The largest response body a sandbox reads from the project API.
pub const MAX_API_RESPONSE_BYTES: usize = bytes_usize(2 * MIB);

// A sandbox's request to the project API, which the leader serves with the
// roles granted to the script its script host names, or else to its
// workload.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiRequest {
    pub session: WorkerSession,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,

    pub method: String,

    // The path under `/v1` with its query, such as `/v1/projects?x=1`.
    pub path: String,

    pub headers: Vec<(String, String)>,

    #[serde(default, with = "capsid_core::encoding")]
    pub body: Vec<u8>,
}

// A sandbox's request to the project API that takes its connection over,
// such as an exec or a TCP connection: the worker sends the request itself
// over the stream that the leader upgrades this one to.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiStream {
    pub session: WorkerSession,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiReply {
    pub status: u16,

    pub headers: Vec<(String, String)>,

    #[serde(default, with = "capsid_core::encoding")]
    pub body: Vec<u8>,
}

impl Call for ApiRequest {
    type Reply = ApiReply;

    fn route(&self) -> Route {
        Route::ProjectApi
    }
}
