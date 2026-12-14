use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use capsid_error::Result;
use capsid_guest_gateway::api::{ApiReply, ApiRequest};
use capsid_model::{ProjectId, ScriptId};

// Where the listeners find the API while the daemon serves it. The API's
// router holds the cluster service, so the API takes itself out when it stops
// rather than keep the service alive.
pub(crate) type Slot = Arc<Mutex<Option<Arc<dyn ScriptApi>>>>;

pub type Answer<'a> = Pin<Box<dyn Future<Output = Result<ApiReply>> + Send + 'a>>;

// The project API as a script reaches it: the daemon wires in the API's
// router, which sits above this crate.
pub trait ScriptApi: Send + Sync {
    fn serve(&self, caller: ScriptCaller, request: ApiRequest) -> Answer<'_>;
}

// The script a forwarded request acts as, which the guest authority checked
// belongs to the calling script host's project.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScriptCaller {
    pub script: ScriptId,

    pub project: ProjectId,
}
