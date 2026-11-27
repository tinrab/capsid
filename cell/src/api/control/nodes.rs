use cell_model::{IdempotentRequest, NodeId, time::UnixMillis};
use cell_model::failure::Loss;

use super::{Owners, Request};
use crate::{
    cluster::controllers,
    drain::{DrainRequest, Inspection as Drain, Policy},
    error::Result,
    node::Report,
    store::ControllerStatus,
};

pub(crate) struct Controllers;

impl Request for Controllers {
    type Reply = ControllerStatus;

    fn run(self, owners: Owners<'_>) -> Result<ControllerStatus> {
        Ok(owners.store.controllers())
    }
}

pub(crate) struct RemoveController {
    pub(crate) member: u64,
}

impl Request for RemoveController {
    type Reply = ControllerStatus;

    fn run(self, Owners { root, store, .. }: Owners<'_>) -> Result<ControllerStatus> {
        controllers::remove(root, store, self.member)?;
        Ok(store.controllers())
    }
}

pub(crate) struct Get;

impl Request for Get {
    type Reply = Report;

    fn run(self, owners: Owners<'_>) -> Result<Report> {
        owners.worker.inspect_node()
    }
}

pub(crate) struct Policies;

impl Request for Policies {
    type Reply = Vec<Policy>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Policy>> {
        Ok(owners.store.list_node_policies()?)
    }
}

pub(crate) struct Losses;

impl Request for Losses {
    type Reply = Vec<Loss>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Loss>> {
        Ok(owners.store.list_worker_losses()?)
    }
}

pub(crate) struct DrainStatus {
    pub(crate) node: NodeId,
}

impl Request for DrainStatus {
    type Reply = Drain;

    fn run(self, owners: Owners<'_>) -> Result<Drain> {
        Ok(owners.store.node_drain(self.node, UnixMillis::now())?)
    }
}

pub(crate) struct StartDrain {
    pub(crate) node: NodeId,

    pub(crate) request: DrainRequest,
}

impl Request for StartDrain {
    type Reply = Drain;

    fn run(self, owners: Owners<'_>) -> Result<Drain> {
        Ok(owners
            .store
            .drain_node(self.node, self.request, UnixMillis::now())?)
    }
}

pub(crate) struct Resume {
    pub(crate) node: NodeId,

    pub(crate) request: IdempotentRequest,
}

impl Request for Resume {
    type Reply = Drain;

    fn run(self, owners: Owners<'_>) -> Result<Drain> {
        Ok(owners
            .store
            .resume_node(self.node, self.request.request_id, UnixMillis::now())?)
    }
}
