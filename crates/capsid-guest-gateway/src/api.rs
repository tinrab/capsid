use capsid_core::units::{KIB, MIB, bytes_usize};
use capsid_model::{AttemptId, InstanceId};
use serde::{Deserialize, Serialize};

// The largest request body a sandbox sends to the project API, which is the
// API's own limit.
pub(crate) const MAX_API_REQUEST_BYTES: usize = bytes_usize(64 * KIB);

// The largest response body a sandbox reads from the project API.
pub const MAX_API_RESPONSE_BYTES: usize = bytes_usize(2 * MIB);

// The sandbox behind a request to the project API. The leader serves it with
// the roles granted to the script its script host names, or else to its
// workload.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiSender {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiRequest {
    pub sender: ApiSender,

    pub method: String,

    // The path under `/v1` with its query, such as `/v1/projects?x=1`.
    pub path: String,

    pub headers: Vec<(String, String)>,

    #[serde(default, with = "capsid_core::encoding")]
    pub body: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiReply {
    pub status: u16,

    pub headers: Vec<(String, String)>,

    #[serde(default, with = "capsid_core::encoding")]
    pub body: Vec<u8>,
}
