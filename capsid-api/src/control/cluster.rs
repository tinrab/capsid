use std::{fs, net::SocketAddr};

use capsid_authority::{Backup, ControllerStatus, ReplicatedConnection, snapshot_id};
use capsid_cluster::controllers;
use capsid_cluster_registry::{self as registry, Registry};
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::SealingKey;
use capsid_identity::Identity;
use capsid_model::{
    IdempotentRequest, NodeId, RequestId,
    access::ApiEndpoint,
    drain::{DrainRequest, Inspection as Drain, Policy},
    edge,
    failure::{Loss, LostWorker},
    gpu::Withdrawal,
    snapshot::{SNAPSHOT_FORMAT, SnapshotHeader},
    versions,
};

use crate::control::addresses;

pub(crate) struct Controllers;

impl Request for Controllers {
    type Reply = ControllerStatus;

    fn run(self, context: Context<'_>) -> Result<ControllerStatus> {
        Ok(context.store.controllers())
    }
}

pub(crate) struct RemoveController {
    pub member: u64,
}

impl Request for RemoveController {
    type Reply = ControllerStatus;

    fn run(self, context: Context<'_>) -> Result<ControllerStatus> {
        controllers::remove(context.root, context.store, self.member)?;
        Ok(context.store.controllers())
    }
}

// Stores where a controller serves the network API, with its membership.
pub(crate) struct RecordApi {
    pub node: NodeId,

    pub api: SocketAddr,
}

impl Request for RecordApi {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Registry::load(context.root, context.store)?.record_api(self.node, self.api)
    }
}

// The network API endpoints of every controller, for `whoami` and clients
// that follow the leader; empty before the cluster exists.
pub(crate) struct ApiEndpoints;

impl Request for ApiEndpoints {
    type Reply = Vec<ApiEndpoint>;

    fn run(self, context: Context<'_>) -> Result<Vec<ApiEndpoint>> {
        if Identity::load_if_present(context.root)?.is_none() {
            return Ok(Vec::new());
        }

        let connection = ReplicatedConnection::open_registry(&context.store.authority())?;
        registry::api_endpoints(&connection)
    }
}

// The node of a consensus member, so a follower can name its leader.
pub(crate) struct MemberNode {
    pub member: u64,
}

impl Request for MemberNode {
    type Reply = Option<NodeId>;

    fn run(self, context: Context<'_>) -> Result<Option<NodeId>> {
        if Identity::load_if_present(context.root)?.is_none() {
            return Ok(None);
        }

        let connection = ReplicatedConnection::open_registry(&context.store.authority())?;
        registry::controller_node(&connection, self.member)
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
    pub node: NodeId,

    pub request_id: RequestId,
}

impl Request for Forget {
    type Reply = LostWorker;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<LostWorker> {
        Ok(context
            .store
            .forget_worker(self.node, self.request_id, context.wall)?)
    }
}

pub(crate) struct LostWorkers;

impl Request for LostWorkers {
    type Reply = Vec<LostWorker>;

    fn run(self, context: Context<'_>) -> Result<Vec<LostWorker>> {
        Ok(context.store.list_lost_workers()?)
    }
}

pub(crate) struct Losses;

impl Request for Losses {
    type Reply = Vec<Loss>;

    fn run(self, context: Context<'_>) -> Result<Vec<Loss>> {
        Ok(context.store.list_worker_losses()?)
    }
}

pub(crate) struct WithdrawGpu {
    pub node: NodeId,

    pub withdrawal: Withdrawal,
}

impl Request for WithdrawGpu {
    type Reply = Withdrawal;

    fn run(self, context: Context<'_>) -> Result<Withdrawal> {
        let Withdrawal { uuid, reason } = &self.withdrawal;
        context
            .store
            .withdraw_gpu(self.node, uuid, reason.as_deref())?;
        Ok(self.withdrawal)
    }
}

pub(crate) struct DrainStatus {
    pub node: NodeId,
}

impl Request for DrainStatus {
    type Reply = Drain;

    fn run(self, context: Context<'_>) -> Result<Drain> {
        let mut drain = context.store.node_drain(self.node, context.wall)?;
        addresses::block(&context, &mut drain)?;
        Ok(drain)
    }
}

pub(crate) struct StartDrain {
    pub node: NodeId,

    pub request: DrainRequest,
}

impl Request for StartDrain {
    type Reply = Drain;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Drain> {
        let mut drain = context
            .store
            .drain_node(self.node, self.request, context.wall)?;
        addresses::block(&context, &mut drain)?;
        Ok(drain)
    }
}

pub(crate) struct Resume {
    pub node: NodeId,

    pub request: IdempotentRequest,
}

impl Request for Resume {
    type Reply = Drain;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Drain> {
        Ok(context
            .store
            .resume_node(self.node, self.request.request_id, context.wall)?)
    }
}

// What a snapshot file holds, gathered on the leader; the API layer
// encrypts it away from the control actor.
pub(crate) struct SnapshotSource {
    pub header: SnapshotHeader,

    pub root: SealingKey,

    pub identity: Vec<u8>,

    pub backup: Backup,
}

pub(crate) struct Snapshot;

impl Request for Snapshot {
    type Reply = SnapshotSource;

    fn run(self, context: Context<'_>) -> Result<SnapshotSource> {
        let root = context
            .keyring
            .root()
            .map_err(|_| Error::conflict("unseal the keyring before saving a snapshot"))?;
        let identity = Identity::load_if_present(context.root)?.ok_or_else(|| {
            Error::conflict(
                "a snapshot is of a cluster's controllers; run capsid cluster init first",
            )
        })?;
        let bytes = fs::read(context.root.cluster().identity())?;
        let backup = context.store.authority().backup()?;
        let header = SnapshotHeader {
            format: SNAPSHOT_FORMAT,
            id: snapshot_id(),
            cluster: identity.info.id,
            authority: backup.epoch.uuid(),
            controller: identity.node,
            member: backup.member,
            index: backup.index,
            schema: versions::STORE_SCHEMA,
            created_at: context.wall,
            data_key: Vec::new(),
            root_seal: context.store.file_seal_envelope()?.unwrap_or_default(),
        };
        Ok(SnapshotSource {
            header,
            root,
            identity: bytes,
            backup,
        })
    }
}

pub(crate) struct AllowEdge {
    pub request: edge::AllowEdge,
}

impl Request for AllowEdge {
    type Reply = edge::AllowEdge;

    fn run(self, context: Context<'_>) -> Result<edge::AllowEdge> {
        let edge::AllowEdge { node, allowed } = self.request;
        context.store.allow_edge(node, allowed)?;
        Ok(self.request)
    }
}
