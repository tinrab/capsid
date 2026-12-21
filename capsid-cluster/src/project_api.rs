use std::{
    future::Future,
    net::IpAddr,
    pin::Pin,
    sync::{Arc, Mutex},
};

use capsid_client::Attachment;
use capsid_error::Result;
use capsid_guest_gateway::api::{ApiReply, ApiRequest};
use capsid_model::{InstanceId, ScriptId, WorkloadId};

// Where the listeners find the API while the daemon serves it. The API's
// router holds the cluster service, so the API takes itself out when it stops
// rather than keep the service alive.
pub(crate) type Slot = Arc<Mutex<Option<Arc<dyn ProjectApi>>>>;

pub type Answer<'a> = Pin<Box<dyn Future<Output = Result<ApiReply>> + Send + 'a>>;

pub type Serving = Pin<Box<dyn Future<Output = ()> + Send>>;

// The API as a sandbox and an edge reach it: the daemon wires in the API's
// router, which sits above this crate.
pub trait ProjectApi: Send + Sync {
    fn serve(&self, caller: ApiCaller, request: ApiRequest) -> Answer<'_>;

    // Serves a connection an edge opened for a client at `client`, which
    // reached it at `origin`, until it ends, as the network listener serves
    // its own.
    fn serve_edge(&self, stream: Attachment, client: IpAddr, origin: String) -> Serving;

    // Serves a connection a sandbox's worker opened for one of its requests
    // that upgrades, as `caller`.
    fn serve_guest(&self, stream: Attachment, caller: ApiCaller) -> Serving;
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
