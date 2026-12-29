use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    RequestId,
    fork::{Fork, ForkRequest},
};
use capsid_relocation::fork;

pub(crate) struct Instance {
    pub target: String,

    pub request: ForkRequest,
}

impl Request for Instance {
    type Reply = Fork;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Fork> {
        fork::fork_instance(&mut context, self.target, self.request)
    }
}

pub(crate) struct Checkpoint {
    pub target: String,

    pub request: ForkRequest,
}

impl Request for Checkpoint {
    type Reply = Fork;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Fork> {
        fork::fork_checkpoint(&mut context, self.target, self.request)
    }
}

pub(crate) struct Get {
    pub id: RequestId,
}

impl Request for Get {
    type Reply = Fork;

    fn run(self, context: Context<'_>) -> Result<Fork> {
        Ok(context.store.find_fork(self.id)?)
    }
}
