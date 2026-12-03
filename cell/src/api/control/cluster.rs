use cell_model::{
    IdempotentRequest, NodeId, RequestId,
    drain::{DrainRequest, Inspection as Drain, Policy},
    failure::{Loss, LostWorker},
};
use cell_store::{ControllerStatus, node::Report};

use crate::{
    cluster::controllers,
    controller::{Context, Request},
    error::Result,
};

pub(crate) struct Controllers;

impl Request for Controllers {
    type Reply = ControllerStatus;

    fn run(self, context: Context<'_>) -> Result<ControllerStatus> {
        Ok(context.store.controllers())
    }
}

pub(crate) struct RemoveController {
    pub(crate) member: u64,
}

impl Request for RemoveController {
    type Reply = ControllerStatus;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<ControllerStatus> {
        controllers::remove(root, store, self.member)?;
        Ok(store.controllers())
    }
}

pub(crate) struct Get;

impl Request for Get {
    type Reply = Report;

    fn run(self, context: Context<'_>) -> Result<Report> {
        context.worker.inspect_node()
    }
}

pub(crate) struct Policies;

impl Request for Policies {
    type Reply = Vec<Policy>;

    fn run(self, context: Context<'_>) -> Result<Vec<Policy>> {
        Ok(context.store.list_node_policies()?)
    }
}

pub(crate) struct Forget {
    pub(crate) node: NodeId,

    pub(crate) request_id: RequestId,
}

impl Request for Forget {
    type Reply = LostWorker;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, Context { store, wall, .. }: Context<'_>) -> Result<LostWorker> {
        Ok(store.forget_worker(self.node, self.request_id, wall)?)
    }
}

pub(crate) struct LostWorkers;

impl Request for LostWorkers {
    type Reply = Vec<LostWorker>;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Vec<LostWorker>> {
        Ok(store.list_lost_workers()?)
    }
}

pub(crate) struct Losses;

impl Request for Losses {
    type Reply = Vec<Loss>;

    fn run(self, context: Context<'_>) -> Result<Vec<Loss>> {
        Ok(context.store.list_worker_losses()?)
    }
}

pub(crate) struct DrainStatus {
    pub(crate) node: NodeId,
}

impl Request for DrainStatus {
    type Reply = Drain;

    fn run(self, context: Context<'_>) -> Result<Drain> {
        Ok(context.store.node_drain(self.node, context.wall)?)
    }
}

pub(crate) struct StartDrain {
    pub(crate) node: NodeId,

    pub(crate) request: DrainRequest,
}

impl Request for StartDrain {
    type Reply = Drain;

    fn run(self, context: Context<'_>) -> Result<Drain> {
        Ok(context
            .store
            .drain_node(self.node, self.request, context.wall)?)
    }
}

pub(crate) struct Resume {
    pub(crate) node: NodeId,

    pub(crate) request: IdempotentRequest,
}

impl Request for Resume {
    type Reply = Drain;

    fn run(self, context: Context<'_>) -> Result<Drain> {
        Ok(context
            .store
            .resume_node(self.node, self.request.request_id, context.wall)?)
    }
}
