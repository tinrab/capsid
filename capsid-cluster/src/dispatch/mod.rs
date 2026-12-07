mod chunks;

use std::{num::NonZeroU64, sync::Arc};

use capsid_attachment::{
    self as attachment, Access, Broker, Target, direct,
    workspace::{self, Phase, Source},
};
use capsid_cluster_registry::{Moment, Registry, Worker};
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{self as guest, GuestReply, calls::GuestCallRequest};
use capsid_host::secret::{self, HostKey};
use capsid_identity::PeerDigest;
use capsid_model::{
    AttemptId, BackupId, CheckpointId, ClusterId, DesiredState, InstanceId, NodeId, TemplateId,
    VolumeId,
    cluster::{Role, WorkerSession},
    execution::{Delivery, Observation, Receipt},
    private_network::Network,
    volume::remote::{self, Snapshot},
};
use capsid_placement::node::{Capability, Report};
use capsid_protocol::ContentDigest;
use capsid_proxy::routes::{self as proxy_routes, Close, Released, RoutePoll};
use capsid_store::ControllerStore;
use capsid_transfer::{Part, Step};
use capsid_workspace_host::data;
use serde::{Deserialize, Serialize};

use crate::{
    egress_authority::{self, EgressCall},
    private_services::{self, Dial, PrivateServiceRequest},
    secret_environment::SecretEnvironmentRequest,
    workspaces::{self, WorkspaceDataRequest},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkerPoll {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<remote::Report>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_image: Option<AttemptId>,
    pub session: WorkerSession,
    pub receipt: Option<Receipt>,
    pub observation: Option<Observation>,
    pub image: Option<InstanceId>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObservationAck {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub sequence: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Polled {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_networks: Option<Vec<Network>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<Snapshot>,
    pub session: WorkerSession,
    pub acknowledged: Option<ObservationAck>,
    pub delivery: Option<Delivery>,
    pub image: Option<Image>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Image {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management: Option<AttemptId>,
    pub instance: InstanceId,
    pub id: ContentDigest,
    #[serde(with = "capsid_protocol::encoding")]
    pub manifest: Vec<u8>,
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
    pub session: WorkerSession,
    // The worker's new allocation, whose source the chunk comes from.
    pub volume: VolumeId,
    pub part: Part,
    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CheckpointChunk {
    pub session: WorkerSession,
    pub instance: InstanceId,
    pub checkpoint: CheckpointId,
    pub part: Part,
    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Upload {
    pub session: WorkerSession,
    pub subject: Subject,
    pub step: Step,
}

// What a worker uploads: a checkpoint the controllers asked to export, or a
// template it captured.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Subject {
    Checkpoint { id: CheckpointId },
    Template { id: TemplateId },
    Volume { id: VolumeId },
    Backup { id: BackupId },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TemplateChunk {
    pub session: WorkerSession,
    pub instance: InstanceId,
    pub template: TemplateId,
    pub part: Part,
    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BundleChunk {
    pub session: WorkerSession,
    pub instance: InstanceId,
    pub bundle: ContentDigest,
    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Asset {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management: Option<AttemptId>,
    pub session: WorkerSession,
    pub instance: InstanceId,
    pub image: ContentDigest,
    pub digest: ContentDigest,
    pub offset: u64,
}

pub(crate) struct Caller {
    pub peer: PeerDigest,
    pub epoch: NonZeroU64,
}

// A call a worker makes on the cluster listener, answered inside the controller actor.
pub(crate) trait WorkerCall: Send + 'static {
    type Reply: Send + 'static;

    fn execute(self, worker: Worker<'_>, secret_key: Option<&HostKey>) -> Result<Self::Reply>;
}

pub(crate) struct WorkerRequest<C> {
    pub caller: Caller,
    pub call: C,
}

impl<C: WorkerCall> Request for WorkerRequest<C> {
    type Reply = C::Reply;

    fn run(self, context: Context<'_>) -> Result<C::Reply> {
        let mut registry = Registry::load(context.store, context.root)?;
        let worker = Worker {
            root: context.root,
            registry: &mut registry,
            store: context.store,
            peer: &self.caller.peer,
            epoch: self.caller.epoch,
            now: Moment {
                wall: context.wall,
                boot_ms: context.boot.ms,
            },
        };
        self.call.execute(worker, context.secret_key)
    }
}

impl WorkerCall for WorkerPoll {
    type Reply = Polled;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<Polled> {
        poll(worker, self)
    }
}

impl WorkerCall for Artifact {
    type Reply = Vec<u8>;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<Vec<u8>> {
        match self {
            Self::Image(request) => chunks::asset(worker, &request),
            Self::Bundle(request) => chunks::bundle(worker, &request),
            Self::Template(request) => chunks::template(worker, &request),
            Self::Checkpoint(request) => chunks::checkpoint(worker, &request),
            Self::Volume(request) => chunks::volume(worker, &request),
        }
    }
}

impl WorkerCall for Upload {
    type Reply = bool;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<bool> {
        chunks::upload(worker, self)
    }
}

impl WorkerCall for SecretEnvironmentRequest {
    type Reply = Vec<u8>;

    fn execute(self, worker: Worker<'_>, secret_key: Option<&HostKey>) -> Result<Vec<u8>> {
        secret_environment(worker, self, secret_key)
    }
}

impl WorkerCall for GuestCallRequest {
    type Reply = GuestReply;

    fn execute(self, worker: Worker<'_>, secret_key: Option<&HostKey>) -> Result<GuestReply> {
        guest(worker, self, secret_key)
    }
}

pub(crate) struct DirectCall {
    pub request: direct::DirectRequest,
    pub broker: Arc<Broker>,
}

impl WorkerCall for DirectCall {
    type Reply = direct::Reply;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<direct::Reply> {
        direct_attachment(worker, &self.request, &self.broker)
    }
}

impl WorkerCall for RoutePoll {
    type Reply = proxy_routes::RouteAssignment;

    fn execute(
        self,
        worker: Worker<'_>,
        _: Option<&HostKey>,
    ) -> Result<proxy_routes::RouteAssignment> {
        proxy_routes::poll_routes(worker, self)
    }
}

impl WorkerCall for Close {
    type Reply = Released;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<Released> {
        proxy_routes::close(worker.registry, worker.peer, self, worker.now.wall)
    }
}

impl WorkerCall for WorkspaceDataRequest {
    type Reply = data::Plan;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<data::Plan> {
        workspaces::execute(worker, self)
    }
}

impl WorkerCall for PrivateServiceRequest {
    type Reply = Option<Dial>;

    fn execute(self, worker: Worker<'_>, _: Option<&HostKey>) -> Result<Option<Dial>> {
        private_services::execute(worker, self)
    }
}

impl WorkerCall for EgressCall {
    type Reply = egress_authority::Reply;

    fn execute(
        self,
        worker: Worker<'_>,
        secret_key: Option<&HostKey>,
    ) -> Result<egress_authority::Reply> {
        egress_authority::execute(worker, self.request, self.channel, secret_key)
    }
}

pub(crate) struct WorkspaceDataCheck {
    pub peer: PeerDigest,
    pub source: Source,
    pub node: NodeId,
}

impl Request for WorkspaceDataCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let registry = Registry::load(context.store, context.root)?;
        if registry
            .authorize(&self.peer, context.wall, Role::Worker)?
            .node
            != self.node
        {
            return Err(Error::denied(
                "workspace source credential changed its node",
            ));
        }

        workspace::authorize(context.store, self.source, Some(self.node), Phase::Serving)?;
        Ok(())
    }
}

pub(crate) struct AttachmentCheck {
    pub target: Target,
    pub access: Access,
}

impl Request for AttachmentCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        attachment::check(context.store, &self.target, self.access, context.wall)
    }
}

pub struct ConfigurePeer(pub Box<capsid_p2p::Config>);

impl Request for ConfigurePeer {
    type Reply = ();

    fn run(self, mut context: Context<'_>) -> Result<()> {
        context.refresh_admission()?;
        let all = context.store.all_instances()?;
        context.worker.configure_peer_profile(&self.0, &all)
    }
}

fn guest(
    worker: Worker<'_>,
    request: GuestCallRequest,
    secret_key: Option<&HostKey>,
) -> Result<GuestReply> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |_| {
        guest::execute(
            root,
            store,
            secret_key,
            Some(request.session.node),
            &request.call,
            now.wall,
        )
    })
}

fn secret_environment(
    worker: Worker<'_>,
    request: SecretEnvironmentRequest,
    secret_key: Option<&HostKey>,
) -> Result<Vec<u8>> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |report| {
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
            instance.project,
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
    worker: Worker<'_>,
    request: &direct::DirectRequest,
    broker: &Broker,
) -> Result<direct::Reply> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    let (target, access, plan) =
        registry.with_execution(peer, request.session, epoch, now, |_| {
            broker.direct_target(request)
        })?;
    let closing = matches!(request.action, direct::Action::Close);
    registry.with_attachment_execution(
        peer,
        request.session,
        epoch,
        (!closing).then_some(&plan),
        now,
        |report| {
            if !report.has(Capability::DirectAttachments) {
                return Err(Error::denied(
                    "worker does not advertise direct attachments",
                ));
            }

            let ready = closing || attachment::ready(store, &target, access, now.wall)?;
            broker.direct_apply(request, ready)
        },
    )
}

fn poll(worker: Worker<'_>, request: WorkerPoll) -> Result<Polled> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    let node = request.session.node;
    let cluster = registry.identity.info.id;
    registry.with_execution(peer, request.session, epoch, now, |report| {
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
            (Some(id), _) => Some(chunks::management_image(
                root, store, node, report, id, now.wall,
            )?),
            (None, Some(id)) => chunks::instance_image(root, store, node, id)?,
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
