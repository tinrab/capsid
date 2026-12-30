use std::{
    fs::{self, File},
    io::BufWriter,
    net::SocketAddr,
};

use capsid_authority::{
    Authority, ControllerStatus, ReplicatedConnection, snapshot_id, write_snapshot,
};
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
    release::RELEASE,
    snapshot::{SNAPSHOT_FORMAT, SnapshotHeader},
    time::UnixMillis,
    versions,
};
use capsid_store::LeavingWorker;

use crate::control::addresses;

pub(crate) struct Controllers;

impl Request for Controllers {
    type Reply = ControllerStatus;

    fn run(self, context: Context<'_>) -> Result<ControllerStatus> {
        Ok(context.store.controllers()?)
    }
}

pub(crate) struct RemoveController {
    pub member: u64,
}

impl Request for RemoveController {
    type Reply = ControllerStatus;

    fn run(self, context: Context<'_>) -> Result<ControllerStatus> {
        capsid_cluster::remove_controller(context.root, context.store, self.member)?;
        Ok(context.store.controllers()?)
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

pub(crate) struct Leaving;

impl Request for Leaving {
    type Reply = Vec<LeavingWorker>;

    fn run(self, context: Context<'_>) -> Result<Vec<LeavingWorker>> {
        Ok(context.store.list_leaving_workers()?)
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

// Lets controllers and workers delete what a restored state doesn't name.
pub(crate) struct AcceptRestore;

impl Request for AcceptRestore {
    type Reply = ControllerStatus;

    fn run(self, context: Context<'_>) -> Result<ControllerStatus> {
        context.store.accept_restore()?;
        Ok(context.store.controllers()?)
    }
}

// What the leader needs to write a snapshot, which takes too long for the
// control actor.
pub(crate) struct SnapshotSource {
    root: SealingKey,

    root_seal: Vec<u8>,

    identity: Identity,

    encoded: Vec<u8>,

    authority: Authority,
}

impl SnapshotSource {
    pub(crate) fn write(self, file: &mut File) -> Result<()> {
        let mut backup = self.authority.backup()?;
        let header = SnapshotHeader {
            format: SNAPSHOT_FORMAT,
            release: RELEASE.to_owned(),
            id: snapshot_id(),
            cluster: self.identity.info.id,
            authority: backup.epoch,
            era: backup.era,
            controller: self.identity.node,
            member: backup.member,
            index: backup.index,
            schema: versions::STORE_SCHEMA,
            created_at: UnixMillis::now(),
            data_key: Vec::new(),
            root_seal: self.root_seal,
        };
        let mut out = BufWriter::new(file);
        write_snapshot(
            &mut out,
            header,
            &self.root,
            &self.encoded,
            &mut backup.file,
        )?;
        Ok(())
    }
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
        Ok(SnapshotSource {
            root,
            root_seal: context.store.file_seal_envelope()?.unwrap_or_default(),
            identity,
            encoded: fs::read(context.root.cluster().identity())?,
            authority: context.store.authority(),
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
