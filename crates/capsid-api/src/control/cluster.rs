use std::{fs, net::SocketAddr};

use capsid_authority::{Backup, ControllerStatus, ReplicatedConnection, snapshot_id};
use capsid_cluster_registry::{self as registry, Registry, placement::worker_inventory};
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::SealingKey;
use capsid_identity::Identity;
use capsid_model::{
    IdempotentRequest, NodeId, RequestId, Valid,
    access::ApiEndpoint,
    drain::{DrainRequest, Inspection as Drain, Policy},
    edge,
    failure::{ForgetPreview, Loss, LostWorker},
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
        capsid_cluster::remove_controller(context.root, context.store, self.member)?;
        Ok(context.store.controllers())
    }
}

// Stores where a controller serves the network API, if it does, with its
// membership.
pub(crate) struct RecordApi {
    pub node: NodeId,

    pub api: Option<SocketAddr>,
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

    pub request: IdempotentRequest,
}

impl Request for Forget {
    type Reply = LostWorker;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<LostWorker> {
        Ok(context
            .store
            .forget_worker(self.node, self.request.request_id, context.wall)?)
    }
}

pub(crate) struct PreviewForget {
    pub node: NodeId,
}

impl Request for PreviewForget {
    type Reply = ForgetPreview;

    fn run(self, context: Context<'_>) -> Result<ForgetPreview> {
        Ok(context.store.preview_forget(self.node)?)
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
    pub withdrawal: Withdrawal,
}

impl Request for WithdrawGpu {
    type Reply = Withdrawal;

    fn run(self, context: Context<'_>) -> Result<Withdrawal> {
        let withdrawal = Valid::create(self.withdrawal)?.into_inner();
        let Withdrawal { uuid, reason } = &withdrawal;
        let nodes = worker_inventory(context.root, context.store)?
            .map_or_else(Vec::new, |(_, nodes)| nodes);
        let node = nodes
            .iter()
            .find(|node| {
                node.report
                    .as_ref()
                    .is_some_and(|report| report.capacity.gpus.iter().any(|gpu| gpu.uuid == *uuid))
            })
            .ok_or_else(|| Error::not_found("no worker reports this GPU"))?
            .id;
        context.store.withdraw_gpu(node, uuid, reason.as_deref())?;
        Ok(withdrawal)
    }
}

pub(crate) struct DrainStatus {
    pub node: NodeId,
}

impl Request for DrainStatus {
    type Reply = Drain;

    fn run(self, context: Context<'_>) -> Result<Drain> {
        let mut drain = context.store.inspect_node_drain(self.node, context.wall)?;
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
        let mut drain =
            context
                .store
                .drain_node(self.node, Valid::create(self.request)?, context.wall)?;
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
        let root = context.keyring.root().map_err(|error| {
            Error::conflict("unseal the keyring before saving a snapshot").with_source(error)
        })?;
        let identity = Identity::load_if_present(context.root)?.ok_or_else(|| {
            Error::conflict(
                "a snapshot is of a cluster's controllers; run `capsid cluster init` first",
            )
        })?;
        let bytes = fs::read(context.root.cluster().identity())?;
        let backup = context.store.authority().backup()?;
        let header = SnapshotHeader {
            format: SNAPSHOT_FORMAT,
            id: snapshot_id(),
            cluster: identity.info.id,
            authority: backup.epoch,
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
        if allowed {
            context.store.allow_edge(node)?;
        } else {
            context.store.deny_edge(node)?;
        }
        Ok(self.request)
    }
}
