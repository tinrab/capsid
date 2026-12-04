use std::{net::SocketAddr, sync::Arc};

use capsid_identity::Identity;
use capsid_model::{
    IdempotentRequest, NodeId, RequestId,
    access::ApiEndpoint,
    drain::{DrainRequest, Inspection as Drain, Policy},
    failure::{Loss, LostWorker},
};
use capsid_store::{ControllerStatus, ReplicatedConnection, node::Report};

use crate::cluster::controllers;
use capsid_controller::{Context, Request};
use capsid_cluster_registry::{self as registry, Registry};
use capsid_error::Result;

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

// Stores where a controller serves the network API, with its membership.
pub(crate) struct RecordApi {
    pub(crate) node: NodeId,

    pub(crate) api: SocketAddr,
}

impl Request for RecordApi {
    type Reply = ();

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<()> {
        let identity = Arc::new(Identity::load(root)?);
        Registry::open(&store.authority(), identity)?.record_api(self.node, self.api)
    }
}

// The network API endpoints of every controller, for `whoami` and clients
// that follow the leader; empty before the cluster exists.
pub(crate) struct ApiEndpoints;

impl Request for ApiEndpoints {
    type Reply = Vec<ApiEndpoint>;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Vec<ApiEndpoint>> {
        if Identity::load_if_present(root)?.is_none() {
            return Ok(Vec::new());
        }

        let connection = ReplicatedConnection::open_registry(&store.authority())?;
        registry::api_endpoints(&connection)
    }
}

// The node of a consensus member, so a follower can name its leader.
pub(crate) struct MemberNode {
    pub(crate) member: u64,
}

impl Request for MemberNode {
    type Reply = Option<NodeId>;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Option<NodeId>> {
        if Identity::load_if_present(root)?.is_none() {
            return Ok(None);
        }

        let connection = ReplicatedConnection::open_registry(&store.authority())?;
        registry::controller_node(&connection, self.member)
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
