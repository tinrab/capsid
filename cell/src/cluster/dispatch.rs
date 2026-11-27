use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    num::NonZeroU64,
    path::Path,
    sync::Arc,
};

use cell_model::{AttemptId, DesiredState, InstanceId, NodeId, time::UnixMillis};
use serde::{Deserialize, Serialize};
use cell_model::cluster::{Labels, Role, WorkerSession};

use super::{
    Identity,
    attachments::{self, Access, Broker, Target, direct},
    egress_authority, guest_calls, private_services,
    proxy::routes as proxy_routes,
    registry::Registry,
    secret_environment,
    workspaces,
};
use crate::{
    cluster::PeerDigest,
    error::{Error, Result},
    execution::{Delivery, Observation, Receipt},
    guest, host, image,
    management::remote::Desired,
    node::{Capability, Report},
    placement::{self, Candidate},
    private_network::Network,
    secrets::{self, HostKey},
    store::{ControllerStore, ManagementLease, StoreError},
    volume::remote::{self, Snapshot},
    workspace::data::{self, Source},
};

pub(crate) const CHUNK_BYTES: usize = 1024 * 1024;
pub(crate) const EXECUTION_BODY_LIMIT: usize = 1024 * 1024;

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
    pub id: String,
    #[serde(with = "cell_protocol::encoding")]
    pub manifest: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Asset {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management: Option<AttemptId>,
    pub session: WorkerSession,
    pub instance: InstanceId,
    pub image: String,
    pub digest: String,
    pub offset: u64,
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
    Asset(Asset),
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

pub(crate) enum ControlRequest {
    Worker {
        caller: Caller,
        call: Call,
    },
    WorkspaceDataCheck {
        peer: PeerDigest,
        source: Source,
        node: NodeId,
    },
    AttachmentCheck {
        target: Target,
        access: Access,
    },
}

pub(crate) fn require_worker(root: &Path, node: NodeId) -> Result<()> {
    require_capability(root, node)
}

fn management_grant(
    store: &ControllerStore,
    node: NodeId,
    id: AttemptId,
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
        || UnixMillis::now().reached(lease.intent.expires_ms)
        || lease.state.terminated()
        || !store.management_accepted(id)?
    {
        return Err(Error::denied(
            "management artifact requires a live accepted grant",
        ));
    }
    Ok(lease)
}

pub(crate) fn require_secret_worker(root: &Path, node: NodeId) -> Result<()> {
    require_worker(root, node)?;
    let identity: Identity = super::private_read(&root.join("cluster/identity.json"))?;
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let capable: bool = registry.connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_sessions WHERE node=?1 AND
            EXISTS(SELECT 1 FROM
            json_each(json_extract(record,'$.phase.last.report.capabilities')) WHERE
            value='secret_environment'))",
        [node.to_string()],
        |row| row.get(0),
    )?;
    if !capable {
        return Err(Error::unsupported(
            "target worker does not support managed secret environments",
        ));
    }
    Ok(())
}

fn require_capability(root: &Path, node: NodeId) -> Result<()> {
    let identity: Identity = super::private_read(&root.join("cluster/identity.json"))?;
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let allowed: bool = registry.connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM nodes WHERE id=?1 AND role='worker' AND revoked=0)",
        [node.to_string()],
        |r| r.get(0),
    )?;
    let capable: bool = registry.connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_sessions WHERE node=?1 AND
        EXISTS(SELECT 1 FROM
        json_each(json_extract(record,'$.phase.last.report.capabilities')) WHERE
        value='execution'))",
        [node.to_string()],
        |r| r.get(0),
    )?;
    if !allowed || !capable {
        return Err(Error::denied(
            "target requires an enrolled active worker running the execution-capable agent",
        ));
    }
    Ok(())
}

pub(crate) fn worker_inventory(root: &Path) -> Result<Option<(u64, Vec<super::Node>)>> {
    let path = root.join("cluster/identity.json");
    if !path.try_exists()? {
        return Ok(None);
    }

    let identity: Identity = super::private_read(&path)?;
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let generation: i64 = registry.connection.query_row(
        "SELECT generation FROM controller_epoch WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    let generation = u64::try_from(generation)?;
    let epoch = NonZeroU64::new(generation)
        .ok_or_else(|| Error::internal("cluster listener has no accepted incarnation"))?;
    let nodes = registry.nodes(epoch, host::boot_time()?.ms)?;
    Ok(Some((generation, nodes)))
}

pub(crate) fn placement_candidates(
    root: &Path,
    labels: &Labels,
) -> Result<Vec<Candidate>> {
    let (_, nodes) = worker_inventory(root)?.ok_or_else(|| {
        Error::busy("cluster placement requires cell cluster init and an enrolled online worker")
    })?;
    Ok(nodes
        .into_iter()
        .filter_map(|node| {
            if node.role != Role::Worker || node.availability != super::Availability::Online
            {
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

pub(crate) fn execute_control(
    root: &Path,
    store: &mut ControllerStore,
    request: ControlRequest,
    secret_key: Option<&HostKey>,
) -> Result<Vec<u8>> {
    let identity: Identity = super::private_read(&root.join("cluster/identity.json"))?;
    let mut registry = Registry::open(&root.join("cluster"), &identity)?;
    match request {
        ControlRequest::Worker { caller, call } => {
            let worker = Worker {
                root,
                identity: &identity,
                registry: &mut registry,
                store,
                caller: &caller,
            };
            worker.execute(call, secret_key)
        }
        ControlRequest::WorkspaceDataCheck { peer, source, node } => {
            if registry.authenticate(&peer, super::now()?)?.node != node {
                return Err(Error::denied(
                    "workspace source credential changed its node",
                ));
            }

            data::authorize(store, source, Some(node), false)?;
            Ok(Vec::new())
        }
        ControlRequest::AttachmentCheck { target, access } => {
            attachments::check(store, &target, access)?;
            Ok(Vec::new())
        }
    }
}

struct Worker<'a, 'r> {
    root: &'a Path,
    identity: &'a Identity,
    registry: &'a mut Registry<'r>,
    store: &'a mut ControllerStore,
    caller: &'a Caller,
}

impl Worker<'_, '_> {
    fn execute(self, call: Call, secret_key: Option<&HostKey>) -> Result<Vec<u8>> {
        let Caller { peer, epoch } = self.caller;
        let epoch = *epoch;
        match call {
            Call::Egress { request, channel } => egress_authority::execute(
                self.store,
                self.registry,
                peer,
                epoch,
                *request,
                channel,
                secret_key,
            ),
            Call::WorkspaceData(request) => {
                let (plan, _, _) = workspaces::execute(
                    self.root,
                    self.store,
                    self.registry,
                    peer,
                    epoch,
                    request,
                )?;
                Ok(plan)
            }
            Call::PrivateServices(request) => private_services::execute(
                self.root,
                self.store,
                self.registry,
                peer,
                epoch,
                request,
            ),
            Call::Guest(request) => self.guest(request),
            Call::SecretEnvironment(request) => self.secret_environment(request, secret_key),
            Call::DirectAttachment { request, broker } => self.direct_attachment(&request, &broker),
            Call::ProxyRoutes(request) => {
                proxy_routes::execute(self.root, self.store, self.registry, peer, epoch, request)
            }
            Call::ProxyClose(request) => proxy_routes::close(self.registry, peer, request),
            Call::Poll(request) => self.poll(*request),
            Call::Asset(request) => self.asset(&request),
        }
    }

    fn guest(self, request: guest_calls::GuestCallRequest) -> Result<Vec<u8>> {
        let (root, store) = (self.root, self.store);
        self.registry.with_execution(
            &self.caller.peer,
            request.session,
            self.caller.epoch,
            |_| {
                let reply = guest::execute(
                    root,
                    store,
                    Some(request.session.node),
                    &request.call,
                    UnixMillis::now(),
                )?;
                Ok(serde_json::to_vec(&reply)?)
            },
        )
    }

    fn secret_environment(
        self,
        request: secret_environment::SecretEnvironmentRequest,
        secret_key: Option<&HostKey>,
    ) -> Result<Vec<u8>> {
        let store = self.store;
        self.registry.with_execution(
            &self.caller.peer,
            request.session,
            self.caller.epoch,
            |report| {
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
                secrets::encode_launch_environment(instance.id, instance.attempt, &environment)
            },
        )
    }

    fn direct_attachment(self, request: &direct::DirectRequest, broker: &Broker) -> Result<Vec<u8>> {
        let Caller { peer, epoch } = self.caller;
        let (target, access, plan) =
            self.registry
                .with_execution(peer, request.session, *epoch, |_| {
                    broker.direct_target(request)
                })?;
        let closing = matches!(request.action, direct::Action::Close);
        let store = self.store;
        self.registry.with_attachment_execution(
            peer,
            request.session,
            *epoch,
            (!closing).then_some(&plan),
            |report| {
                if !report.has(Capability::DirectAttachments) {
                    return Err(Error::denied(
                        "worker does not advertise direct attachments",
                    ));
                }

                let ready = closing || attachments::ready(store, &target, access)?;
                Ok(serde_json::to_vec(&broker.direct_apply(request, ready)?)?)
            },
        )
    }

    fn poll(self, request: WorkerPoll) -> Result<Vec<u8>> {
        let Self {
            root,
            identity,
            registry,
            store,
            caller,
        } = self;
        let node = request.session.node;
        registry.with_execution(&caller.peer, request.session, caller.epoch, |report| {
            let volumes = match &request.volumes {
                Some(facts) => volume_snapshot(store, identity, node, report, facts)?,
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
                (Some(id), _) => Some(management_image(root, store, node, report, id)?),
                (None, Some(id)) => instance_image(root, store, node, id)?,
                (None, None) => None,
            };
            let delivery = delivery.map(|command| Delivery {
                session: WorkerSession {
                    cluster: identity.info.id,
                    node,
                    agent: request.session.agent,
                    controller_epoch: caller.epoch,
                },
                command,
            });
            let private_networks = if report.has(Capability::PrivateNetworks) {
                Some(store.list_private_networks()?)
            } else {
                None
            };
            Ok(serde_json::to_vec(&Polled {
                private_networks,
                volumes,
                session: request.session,
                acknowledged,
                delivery,
                image,
            })?)
        })
    }

    fn asset(self, request: &Asset) -> Result<Vec<u8>> {
        let Self {
            root,
            registry,
            store,
            caller,
            ..
        } = self;
        registry.with_execution(&caller.peer, request.session, caller.epoch, |report| {
            let allowed_image = match request.management {
                Some(id) => {
                    if !report.has(Capability::Management) {
                        return Err(Error::denied(
                            "worker has no management artifact capability",
                        ));
                    }

                    let lease = management_grant(store, request.session.node, id)?;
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
                || allowed_image.as_deref() != Some(request.image.as_str())
                || !image::valid_content_id(&request.digest)
            {
                return Err(Error::denied(
                    "artifact does not belong to an assigned worker image",
                ));
            }
            read_chunk(root, request)
        })
    }
}

fn volume_snapshot(
    store: &mut ControllerStore,
    identity: &Identity,
    node: NodeId,
    report: &Report,
    facts: &remote::Report,
) -> Result<Option<Snapshot>> {
    if !report.has(Capability::RemoteVolumes) {
        return Err(Error::denied("worker has no volume capability"));
    }

    let snapshot = store.volume_snapshot(identity.info.id, node)?;
    store.observe_volumes(&snapshot, facts)?;
    let snapshot = store.volume_snapshot(identity.info.id, node)?;
    let current = remote::digest(&snapshot)?;
    Ok((facts.digest.as_deref() != Some(current.as_str())).then_some(snapshot))
}

fn prepared_manifest(root: &Path, image: &str) -> Result<Vec<u8>> {
    Ok(fs::read(
        root.join("images").join(image).join("prepared.json"),
    )?)
}

fn management_image(
    root: &Path,
    store: &ControllerStore,
    node: NodeId,
    report: &Report,
    id: AttemptId,
) -> Result<Image> {
    if !report.has(Capability::Management) {
        return Err(Error::denied("worker has no management image capability"));
    }

    let lease = management_grant(store, node, id)?;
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
    let directory = root.join("images").join(&request.image);
    let manifest = fs::read(directory.join("prepared.json"))?;
    let objects = image::transfer_objects(&request.image, &manifest)?;
    let object = objects
        .iter()
        .find(|object| object.digest.hex() == request.digest)
        .ok_or_else(|| Error::denied("artifact is outside the assigned image"))?;
    if request.offset >= object.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let mut file = File::open(directory.join(&request.digest))?;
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
