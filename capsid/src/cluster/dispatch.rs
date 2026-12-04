use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    num::NonZeroU64,
    path::Path,
    sync::Arc,
};

use capsid_egress::grants::{self, Handle};
use capsid_host::{
    StateLayout,
    secret::{self, HostKey},
};
use capsid_identity::{Identity, PeerDigest};
use capsid_model::{
    AttemptId, BackupId, CheckpointId, ClusterId, DesiredState, InstanceId, NodeId, TemplateId,
    VolumeId,
    checkpoint::{Export, State},
    cluster::{Labels, Role, WorkerSession},
    execution::{Delivery, Observation, Receipt},
    management::Desired,
    private_network::Network,
    template,
    time::UnixMillis,
    volume::{
        self,
        remote::{self, Snapshot},
    },
};
use capsid_protocol::ContentDigest;
use capsid_store::{
    ControllerStore, ManagementLease, StoreError,
    node::{Capability, Report},
    placement::{self, Candidate},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    attachments::direct,
    egress_authority, guest_calls, private_services,
    proxy::routes as proxy_routes,
    registry::{self, Registry},
    secret_environment, workspaces,
};
use crate::{attachment::{self, Access, Broker, Target}, controller::{Context, Request}, guest::{self, GuestReply}, workspace::data::{self, Source}};
use capsid_template::transfer;
use capsid_volume::transfer as volumes;
use capsid_transfer::{Part, Step, checkpoint as checkpoints};
use capsid_bundle as bundle;
use capsid_artifact::image;
use capsid_error::{Error, Result};

pub(crate) const CHUNK_BYTES: usize = 1024 * 1024;
pub(crate) const EXECUTION_BODY_LIMIT: usize = 1024 * 1024;

// An upload step carries one extent of at most CHUNK_BYTES in base64.
pub(crate) const UPLOAD_BODY_LIMIT: usize = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkerPoll {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) volumes: Option<remote::Report>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) management_image: Option<AttemptId>,
    pub(crate) session: WorkerSession,
    pub(crate) receipt: Option<Receipt>,
    pub(crate) observation: Option<Observation>,
    pub(crate) image: Option<InstanceId>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObservationAck {
    pub(crate) instance: InstanceId,
    pub(crate) attempt: AttemptId,
    pub(crate) sequence: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Polled {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) private_networks: Option<Vec<Network>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) volumes: Option<Snapshot>,
    pub(crate) session: WorkerSession,
    pub(crate) acknowledged: Option<ObservationAck>,
    pub(crate) delivery: Option<Delivery>,
    pub(crate) image: Option<Image>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Image {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) management: Option<AttemptId>,
    pub(crate) instance: InstanceId,
    pub(crate) id: ContentDigest,
    #[serde(with = "capsid_protocol::encoding")]
    pub(crate) manifest: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Artifact {
    Image(Asset),
    Bundle(BundleChunk),
    Template(TemplateChunk),
    Checkpoint(CheckpointChunk),
    Volume(VolumeChunk),
}

// A piece of the data of the volume that a worker's new allocation imports.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VolumeChunk {
    pub(crate) session: WorkerSession,
    // The worker's new allocation, whose source the chunk comes from.
    pub(crate) volume: VolumeId,
    pub(crate) part: Part,
    pub(crate) offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CheckpointChunk {
    pub(crate) session: WorkerSession,
    pub(crate) instance: InstanceId,
    pub(crate) checkpoint: Uuid,
    pub(crate) part: Part,
    pub(crate) offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Upload {
    pub(crate) session: WorkerSession,
    pub(crate) subject: Subject,
    pub(crate) step: Step,
}

// What a worker uploads: a checkpoint the controllers asked to export, or a
// template it captured.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Subject {
    Checkpoint { id: Uuid },
    Template { id: TemplateId },
    Volume { id: VolumeId },
    Backup { id: BackupId },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TemplateChunk {
    pub(crate) session: WorkerSession,
    pub(crate) instance: InstanceId,
    pub(crate) template: TemplateId,
    pub(crate) part: Part,
    pub(crate) offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BundleChunk {
    pub(crate) session: WorkerSession,
    pub(crate) instance: InstanceId,
    pub(crate) bundle: ContentDigest,
    pub(crate) offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Asset {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) management: Option<AttemptId>,
    pub(crate) session: WorkerSession,
    pub(crate) instance: InstanceId,
    pub(crate) image: ContentDigest,
    pub(crate) digest: ContentDigest,
    pub(crate) offset: u64,
}

pub(crate) struct Caller {
    pub(crate) peer: PeerDigest,
    pub(crate) epoch: NonZeroU64,
}

pub(crate) enum Call {
    Egress {
        request: Box<egress_authority::AuthorityRequest>,
        channel: egress_authority::Channel,
    },
    WorkspaceData(workspaces::WorkspaceDataRequest),
    PrivateServices(private_services::PrivateServiceRequest),
    SecretEnvironment(secret_environment::SecretEnvironmentRequest),
    Guest(guest_calls::GuestCallRequest),
    DirectAttachment {
        request: direct::DirectRequest,
        broker: Arc<Broker>,
    },
    ProxyRoutes(proxy_routes::RoutePoll),
    ProxyClose(proxy_routes::Close),
    Poll(Box<WorkerPoll>),
    Asset(Artifact),
    Upload(Box<Upload>),
}

impl Call {
    #[cfg(feature = "fault-injection")]
    pub(crate) fn termination(&self) -> Option<AttemptId> {
        match self {
            Self::Egress { request, .. } => match &request.action {
                egress_authority::Action::Terminated { owner, .. } => Some(owner.attempt),
                _ => None,
            },
            _ => None,
        }
    }
}

// What a worker call answers; the cluster listener serializes it at the edge.
pub(crate) enum Reply {
    Empty,
    Bytes(Vec<u8>),
    Polled(Box<Polled>),
    Plan(data::Plan),
    Dial(Box<private_services::Dial>),
    Guest(GuestReply),
    Direct(direct::Reply),
    Grant(Handle),
    Account(grants::Response),
    Routes(Box<proxy_routes::Snapshot>),
    Released(proxy_routes::Released),
}

impl Reply {
    pub(crate) fn encode(self) -> Result<Vec<u8>> {
        let bytes = match self {
            Self::Empty => serde_json::to_vec(&())?,
            Self::Bytes(bytes) => bytes,
            Self::Polled(polled) => serde_json::to_vec(&polled)?,
            Self::Plan(plan) => serde_json::to_vec(&plan)?,
            Self::Dial(dial) => serde_json::to_vec(&dial)?,
            Self::Guest(reply) => serde_json::to_vec(&reply)?,
            Self::Direct(reply) => serde_json::to_vec(&reply)?,
            Self::Grant(handle) => serde_json::to_vec(&handle)?,
            Self::Account(response) => serde_json::to_vec(&response)?,
            Self::Routes(snapshot) => serde_json::to_vec(&snapshot)?,
            Self::Released(released) => serde_json::to_vec(&released)?,
        };
        Ok(bytes)
    }
}

pub(crate) struct WorkerRequest {
    pub(crate) caller: Caller,
    pub(crate) call: Call,
}

impl Request for WorkerRequest {
    type Reply = Reply;

    fn run(self, context: Context<'_>) -> Result<Reply> {
        let mut registry = Registry::load(context.store, context.root)?;
        let worker = Worker {
            root: context.root,
            registry: &mut registry,
            store: context.store,
            peer: &self.caller.peer,
            epoch: self.caller.epoch,
            now: context.wall,
        };
        worker.execute(self.call, context.secret_key)
    }
}

pub(crate) struct WorkspaceDataCheck {
    pub(crate) peer: PeerDigest,
    pub(crate) source: Source,
    pub(crate) node: NodeId,
}

impl Request for WorkspaceDataCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let registry = Registry::load(context.store, context.root)?;
        if registry
            .authenticate(&self.peer, UnixMillis::now(), Role::Worker)?
            .node
            != self.node
        {
            return Err(Error::denied(
                "workspace source credential changed its node",
            ));
        }

        data::authorize(context.store, self.source, Some(self.node), false)?;
        Ok(())
    }
}

pub(crate) struct AttachmentCheck {
    pub(crate) target: Target,
    pub(crate) access: Access,
}

impl Request for AttachmentCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        attachment::check(context.store, &self.target, self.access)
    }
}

pub(crate) struct ConfigurePeer(pub(crate) Box<capsid_p2p::Config>);

impl Request for ConfigurePeer {
    type Reply = ();

    fn run(self, mut context: Context<'_>) -> Result<()> {
        context.refresh_admission()?;
        let all = context.store.list_instances()?;
        context.worker.configure_peer_profile(&self.0, &all)
    }
}

fn management_grant(
    store: &ControllerStore,
    node: NodeId,
    id: AttemptId,
    now: UnixMillis,
) -> Result<ManagementLease> {
    let lease = store.find_management_lease(id).map_err(|error| {
        if matches!(error, StoreError::NotFound { .. }) {
            Error::denied("management artifact has no accepted grant")
        } else {
            error.into()
        }
    })?;
    if lease.node != node
        || lease.intent.desired != Desired::Open
        || now.reached(lease.intent.expires_ms)
        || lease.state.terminated()
        || !store.management_accepted(id)?
    {
        return Err(Error::denied(
            "management artifact requires a live accepted grant",
        ));
    }
    Ok(lease)
}

// The capability gate for work aimed at one worker; it may be offline.
pub(crate) fn require_worker(
    store: &ControllerStore,
    root: &Path,
    node: NodeId,
    required: &[Capability],
) -> Result<Report> {
    Registry::load(store, root)?.require_worker(node, required)
}

// The capability gate for work that needs the worker online now.
pub(crate) fn require_online_worker(
    store: &ControllerStore,
    root: &Path,
    node: NodeId,
    required: &[Capability],
) -> Result<Report> {
    Registry::load(store, root)?.require_online_worker(node, required)
}

pub(crate) fn worker_inventory(
    store: &ControllerStore,
    root: &Path,
) -> Result<Option<(u64, Vec<super::Node>)>> {
    let Some(identity) = Identity::load_if_present(root)? else {
        return Ok(None);
    };
    let registry = Registry::open(&store.authority(), identity)?;
    let epoch = registry::accepted_epoch(&registry.connection)?;
    let nodes = registry.nodes(epoch, capsid_host::boot_time()?.ms)?;
    Ok(Some((epoch.get(), nodes)))
}

pub(crate) fn placement_candidates(
    store: &ControllerStore,
    root: &Path,
    labels: &Labels,
) -> Result<Vec<Candidate>> {
    let (_, nodes) = worker_inventory(store, root)?.ok_or_else(|| {
        Error::busy("cluster placement requires capsid cluster init and an enrolled online worker")
    })?;
    Ok(nodes
        .into_iter()
        .filter_map(|node| {
            if !node.serves(&[]) {
                return None;
            }

            let report = node.report?;
            placement::labels_match(labels, &report).then_some(Candidate {
                node: node.id,
                report,
            })
        })
        .collect())
}

// The placement candidates that can restore a checkpoint with this manifest.
pub(crate) fn restore_candidates(
    store: &ControllerStore,
    root: &Path,
    labels: &Labels,
    manifest: &capsid_model::checkpoint::Manifest,
) -> Result<Vec<Candidate>> {
    Ok(placement_candidates(store, root, labels)?
        .into_iter()
        .filter(|candidate| {
            candidate.report.has(Capability::Execution)
                && candidate.report.restore.as_ref() == Some(&manifest.compatibility)
        })
        .collect())
}

pub(crate) struct Worker<'a> {
    pub(crate) root: &'a Path,
    pub(crate) registry: &'a mut Registry,
    pub(crate) store: &'a mut ControllerStore,
    pub(crate) peer: &'a PeerDigest,
    pub(crate) epoch: NonZeroU64,
    pub(crate) now: UnixMillis,
}

impl Worker<'_> {
    fn execute(self, call: Call, secret_key: Option<&HostKey>) -> Result<Reply> {
        match call {
            Call::Egress { request, channel } => {
                egress_authority::execute(self, *request, channel, secret_key)
            }
            Call::WorkspaceData(request) => workspaces::execute(self, request).map(Reply::Plan),
            Call::PrivateServices(request) => private_services::execute(self, request),
            Call::Guest(request) => self.guest(request).map(Reply::Guest),
            Call::SecretEnvironment(request) => self
                .secret_environment(request, secret_key)
                .map(Reply::Bytes),
            Call::DirectAttachment { request, broker } => {
                self.direct_attachment(&request, &broker).map(Reply::Direct)
            }
            Call::ProxyRoutes(request) => proxy_routes::execute(self, request)
                .map(|snapshot| Reply::Routes(Box::new(snapshot))),
            Call::ProxyClose(request) => {
                proxy_routes::close(self.registry, self.peer, request).map(Reply::Released)
            }
            Call::Poll(request) => self
                .poll(*request)
                .map(|polled| Reply::Polled(Box::new(polled))),
            Call::Asset(Artifact::Image(request)) => self.asset(&request).map(Reply::Bytes),
            Call::Asset(Artifact::Bundle(request)) => self.bundle(&request).map(Reply::Bytes),
            Call::Asset(Artifact::Template(request)) => self.template(&request).map(Reply::Bytes),
            Call::Asset(Artifact::Checkpoint(request)) => {
                self.checkpoint(&request).map(Reply::Bytes)
            }
            Call::Asset(Artifact::Volume(request)) => self.volume(&request).map(Reply::Bytes),
            Call::Upload(request) => self.upload(*request).map(Reply::Bytes),
        }
    }

    fn guest(self, request: guest_calls::GuestCallRequest) -> Result<GuestReply> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            now,
        } = self;
        registry.with_execution(peer, request.session, epoch, |_| {
            guest::execute(root, store, Some(request.session.node), &request.call, now)
        })
    }

    fn secret_environment(
        self,
        request: secret_environment::SecretEnvironmentRequest,
        secret_key: Option<&HostKey>,
    ) -> Result<Vec<u8>> {
        let Self {
            registry,
            store,
            peer,
            epoch,
            ..
        } = self;
        registry.with_execution(peer, request.session, epoch, |report| {
            if !report.has(Capability::SecretEnvironment) {
                return Err(Error::denied(
                    "worker has no managed environment capability",
                ));
            }

            let instance = store.secret_execution_instance(
                request.session.node,
                request.instance,
                request.attempt,
                request.command,
            )?;
            let environment = store.resolve_secret_environment(
                secret_key,
                &instance.spec.secret_environment,
                &instance.spec.environment,
                &instance.spec.argv,
                &instance.spec.process,
            )?;
            secret::encode_launch_environment(instance.id, instance.attempt, &environment)
                .map_err(Into::into)
        })
    }

    fn direct_attachment(
        self,
        request: &direct::DirectRequest,
        broker: &Broker,
    ) -> Result<direct::Reply> {
        let Self {
            registry,
            store,
            peer,
            epoch,
            ..
        } = self;
        let (target, access, plan) =
            registry.with_execution(peer, request.session, epoch, |_| {
                broker.direct_target(request)
            })?;
        let closing = matches!(request.action, direct::Action::Close);
        registry.with_attachment_execution(
            peer,
            request.session,
            epoch,
            (!closing).then_some(&plan),
            |report| {
                if !report.has(Capability::DirectAttachments) {
                    return Err(Error::denied(
                        "worker does not advertise direct attachments",
                    ));
                }

                let ready = closing || attachment::ready(store, &target, access)?;
                broker.direct_apply(request, ready)
            },
        )
    }

    fn poll(self, request: WorkerPoll) -> Result<Polled> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            now,
        } = self;
        let node = request.session.node;
        let cluster = registry.identity.info.id;
        registry.with_execution(peer, request.session, epoch, |report| {
            let volumes = match &request.volumes {
                Some(facts) => volume_snapshot(store, cluster, node, report, facts)?,
                None => None,
            };
            let delivery = store.worker_command(node, request.receipt.as_ref())?;
            let acknowledged = match &request.observation {
                Some(observation) => {
                    store.worker_observation(node, observation)?;
                    Some(ObservationAck {
                        instance: observation.instance.id,
                        attempt: observation.instance.attempt,
                        sequence: observation.sequence,
                    })
                }
                None => None,
            };
            let running = request.image.or_else(|| {
                delivery
                    .as_ref()
                    .filter(|delivery| delivery.instance.desired == DesiredState::Running)
                    .map(|delivery| delivery.instance.id)
            });
            let image = match (request.management_image, running) {
                (Some(_), _) if request.image.is_some() => {
                    return Err(Error::invalid("image poll selects two roles"));
                }
                (Some(id), _) => Some(management_image(root, store, node, report, id, now)?),
                (None, Some(id)) => instance_image(root, store, node, id)?,
                (None, None) => None,
            };
            let delivery = delivery.map(|command| Delivery {
                session: WorkerSession {
                    cluster,
                    node,
                    agent: request.session.agent,
                    controller_epoch: epoch,
                },
                command,
            });
            let private_networks = if report.has(Capability::PrivateNetworks) {
                Some(store.list_private_networks()?)
            } else {
                None
            };
            Ok(Polled {
                private_networks,
                volumes,
                session: request.session,
                acknowledged,
                delivery,
                image,
            })
        })
    }

    fn asset(self, request: &Asset) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            now,
        } = self;
        registry.with_execution(peer, request.session, epoch, |report| {
            let allowed_image = match request.management {
                Some(id) => {
                    if !report.has(Capability::Management) {
                        return Err(Error::denied(
                            "worker has no management artifact capability",
                        ));
                    }

                    let lease = management_grant(store, request.session.node, id, now)?;
                    if lease.intent.instance != request.instance {
                        return Err(Error::denied(
                            "management artifact belongs to another instance",
                        ));
                    }
                    lease.intent.runtime_image
                }
                None => Some(store.find_instance(request.instance)?.spec.image),
            };
            let instance = store.find_instance(request.instance)?;
            if instance.worker != Some(request.session.node)
                || allowed_image.as_ref() != Some(&request.image)
            {
                return Err(Error::denied(
                    "artifact does not belong to an assigned worker image",
                ));
            }
            read_chunk(root, request)
        })
    }

    fn bundle(self, request: &BundleChunk) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            ..
        } = self;
        registry.with_execution(peer, request.session, epoch, |_| {
            let instance = store.find_instance(request.instance)?;
            if instance.worker != Some(request.session.node)
                || !instance
                    .spec
                    .bundles
                    .iter()
                    .any(|mount| mount.bundle == request.bundle)
            {
                return Err(Error::denied(
                    "bundle does not belong to an assigned worker instance",
                ));
            }
            bundle::read_chunk(root, &request.bundle, request.offset, CHUNK_BYTES)
        })
    }

    fn template(self, request: &TemplateChunk) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            ..
        } = self;
        registry.with_execution(peer, request.session, epoch, |_| {
            let instance = store.find_instance(request.instance)?;
            if instance.worker != Some(request.session.node)
                || instance.spec.template.as_ref().map(|disk| disk.id) != Some(request.template)
            {
                return Err(Error::denied(
                    "template does not belong to an assigned worker instance",
                ));
            }
            transfer::read(root, request.template, &request.part, request.offset)
        })
    }

    // Serves a checkpoint exported to the controllers to a worker that
    // restores it.
    fn checkpoint(self, request: &CheckpointChunk) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            ..
        } = self;
        registry.with_execution(peer, request.session, epoch, |_| {
            let instance = store.find_instance(request.instance)?;
            let source = store.checkpoint_restore(instance.id, instance.attempt)?;
            if instance.worker != Some(request.session.node)
                || source.map(|source| source.checkpoint) != Some(request.checkpoint)
            {
                return Err(Error::denied(
                    "checkpoint does not belong to an assigned worker restore",
                ));
            }

            let record = store.find_checkpoint(CheckpointId::from_uuid(request.checkpoint))?;
            if record.export != Some(Export::Ready) || !checkpoints::present(root, record.id) {
                return Err(Error::busy(
                    "checkpoint is still being exported to the controllers",
                ));
            }
            checkpoints::read(root, record.id, &request.part, request.offset)
        })
    }

    fn volume(self, request: &VolumeChunk) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            ..
        } = self;
        registry.with_execution(peer, request.session, epoch, |_| {
            let node = request.session.node;
            match store.find_volume(request.volume)?.source {
                Some(volume::Source::Volume { id }) => {
                    let source = store.volume_import(id, node)?;
                    if source.moving.as_ref().map(|moving| moving.export)
                        != Some(volume::Export::Ready)
                    {
                        return Err(Error::busy(
                            "the moving volume is still being exported to the controllers",
                        ));
                    }
                    volumes::read(root, source.id, &request.part, request.offset)
                }
                Some(volume::Source::Backup { .. }) => {
                    let backup = store.backup_import(request.volume, node)?;
                    volumes::read_backup(root, backup.id, &request.part, request.offset)
                }
                None => Err(Error::conflict("the volume imports no data")),
            }
        })
    }

    // Receives a checkpoint that the worker holding it exports, a template
    // that a worker captured from an instance it ran, or the data of a
    // volume that moves.
    fn upload(self, request: Upload) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            peer,
            epoch,
            now,
            ..
        } = self;
        let node = request.session.node;
        let finished = registry.with_execution(peer, request.session, epoch, |_| match request
            .subject
        {
            Subject::Checkpoint { id } => receive_checkpoint(root, store, node, id, request.step),
            Subject::Template { id } => receive_template(root, store, node, id, request.step),
            Subject::Volume { id } => receive_volume(root, store, node, id, request.step),
            Subject::Backup { id } => receive_backup(root, store, node, id, request.step, now),
        })?;
        Ok(serde_json::to_vec(&finished)?)
    }
}

fn source_worker(store: &ControllerStore, instance: InstanceId, node: NodeId) -> Result<()> {
    if store.find_instance(instance)?.worker != Some(node) {
        return Err(Error::denied(
            "the upload belongs to an instance of another worker",
        ));
    }
    Ok(())
}

fn receive_checkpoint(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: Uuid,
    step: Step,
) -> Result<bool> {
    let record = store.find_checkpoint(CheckpointId::from_uuid(id))?;
    source_worker(store, record.instance, node)?;
    if record.state != State::Ready {
        return Err(Error::conflict("checkpoint is not ready to export"));
    }

    match record.export {
        Some(Export::Ready) => Ok(true),
        Some(Export::Requested) => {
            let manifest = record
                .manifest
                .as_ref()
                .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
            let finished = checkpoints::receive(root, manifest, step)?;
            if finished {
                store.finish_checkpoint_export(record.id)?;
            }
            Ok(finished)
        }
        None => Err(Error::conflict("checkpoint export was not requested")),
    }
}

fn receive_template(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: TemplateId,
    step: Step,
) -> Result<bool> {
    let record = store.find_template(id)?;
    source_worker(store, record.instance, node)?;
    // A capture the operator removed or that already finished needs no more.
    if record.state != template::State::Creating {
        return Ok(true);
    }

    let mut next = record.clone();
    next.blocked = None;
    if let Step::Fail { reason } = step {
        next.state = template::State::Failed { reason };
        store.observe_template(&record, &next)?;
        return Ok(true);
    }

    let Some(manifest) = transfer::receive(root, &record, step)? else {
        return Ok(false);
    };
    next.manifest = Some(manifest);
    next.state = template::State::Ready;
    store.observe_template(&record, &next)?;
    Ok(true)
}

fn receive_volume(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: VolumeId,
    step: Step,
) -> Result<bool> {
    let record = store.find_volume(id)?;
    if record.worker != Some(node) {
        return Err(Error::denied(
            "the upload belongs to a volume of another worker",
        ));
    }

    match record.moving.as_ref().map(|moving| moving.export) {
        Some(volume::Export::Ready) => Ok(true),
        Some(volume::Export::Requested) => {
            if let Step::Fail { reason } = step {
                return Err(Error::internal(format!(
                    "the worker could not export the volume: {reason}"
                )));
            }

            let finished = volumes::receive(root, &record, step)?;
            if finished {
                store.finish_volume_export(record.id)?;
            }
            Ok(finished)
        }
        None => Err(Error::conflict("the volume is not moving")),
    }
}

fn receive_backup(
    root: &Path,
    store: &mut ControllerStore,
    node: NodeId,
    id: BackupId,
    step: Step,
    now: UnixMillis,
) -> Result<bool> {
    let record = store.find_backup(id)?;
    if record.worker != Some(node) {
        return Err(Error::denied(
            "the upload belongs to a backup of another worker",
        ));
    }

    match record.state {
        volume::backup::State::Ready => Ok(true),
        volume::backup::State::Failed { .. } => Err(Error::conflict("the backup failed")),
        volume::backup::State::Creating => {
            if let Step::Fail { reason } = step {
                store.fail_backup(id, &reason)?;
                return Ok(true);
            }

            let finished = volumes::receive_backup(root, &record, step)?;
            if finished {
                store.finish_backup(id, now)?;
            }
            Ok(finished)
        }
    }
}

fn volume_snapshot(
    store: &mut ControllerStore,
    cluster: ClusterId,
    node: NodeId,
    report: &Report,
    facts: &remote::Report,
) -> Result<Option<Snapshot>> {
    if !report.has(Capability::RemoteVolumes) {
        return Err(Error::denied("worker has no volume capability"));
    }

    let snapshot = store.volume_snapshot(cluster, node)?;
    store.observe_volumes(&snapshot, facts)?;
    let snapshot = store.volume_snapshot(cluster, node)?;
    let current = remote::digest(&snapshot)?;
    Ok((facts.digest.as_deref() != Some(current.as_str())).then_some(snapshot))
}

fn prepared_manifest(root: &Path, id: &ContentDigest) -> Result<Vec<u8>> {
    Ok(fs::read(root.image(id).manifest())?)
}

fn management_image(
    root: &Path,
    store: &ControllerStore,
    node: NodeId,
    report: &Report,
    id: AttemptId,
    now: UnixMillis,
) -> Result<Image> {
    if !report.has(Capability::Management) {
        return Err(Error::denied("worker has no management image capability"));
    }

    let lease = management_grant(store, node, id, now)?;
    let image = lease
        .intent
        .runtime_image
        .ok_or_else(|| Error::denied("management grant has no runtime variant"))?;
    Ok(Image {
        management: Some(id),
        instance: lease.intent.instance,
        manifest: prepared_manifest(root, &image)?,
        id: image,
    })
}

fn instance_image(
    root: &Path,
    store: &ControllerStore,
    node: NodeId,
    id: InstanceId,
) -> Result<Option<Image>> {
    let instance = store.find_instance(id)?;
    if instance.worker != Some(node) {
        return Err(Error::denied("image request belongs to another worker"));
    }

    if instance.desired != DesiredState::Running {
        return Ok(None);
    }
    Ok(Some(Image {
        management: None,
        instance: id,
        manifest: prepared_manifest(root, &instance.spec.image)?,
        id: instance.spec.image,
    }))
}

fn read_chunk(root: &Path, request: &Asset) -> Result<Vec<u8>> {
    let directory = root.image(&request.image);
    let manifest = fs::read(directory.manifest())?;
    let objects = image::transfer_objects(&request.image, &manifest)?;
    let object = objects
        .iter()
        .find(|object| object.digest == request.digest)
        .ok_or_else(|| Error::denied("artifact is outside the assigned image"))?;
    if request.offset >= object.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let mut file = File::open(directory.join(request.digest.hex()))?;
    if file.metadata()?.len() != object.bytes {
        return Err(Error::internal(
            "cached artifact length differs from its manifest",
        ));
    }

    file.seek(SeekFrom::Start(request.offset))?;
    let mut bytes = Vec::with_capacity(CHUNK_BYTES);
    file.take(CHUNK_BYTES as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}
