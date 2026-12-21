use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use capsid_error::Result;
use capsid_guest_gateway::api::{ApiReply, ApiRequest};
use capsid_model::{InstanceId, ScriptId, WorkloadId};

// Where the listeners find the API while the daemon serves it. The API's
// router holds the cluster service, so the API takes itself out when it stops
// rather than keep the service alive.
pub(crate) type Slot = Arc<Mutex<Option<Arc<dyn ProjectApi>>>>;

pub type Answer<'a> = Pin<Box<dyn Future<Output = Result<ApiReply>> + Send + 'a>>;

// The project API as a sandbox reaches it: the daemon wires in the API's
// router, which sits above this crate.
pub trait ProjectApi: Send + Sync {
    fn serve(&self, caller: ApiCaller, request: ApiRequest) -> Answer<'_>;
}

// Who a forwarded request acts as, which the guest authority checked: a
// script of the calling script host's project, or the workload of the
// calling sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiCaller {
    Script(ScriptId),

    Workload {
        workload: WorkloadId,

        instance: InstanceId,
    },
}
