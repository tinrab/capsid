//! Worker execution requests run through the existing single controller owner.

use crate::node::Capability;
use crate::versions;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    num::NonZeroU64,
    path::Path,
};

use super::{Identity, registry::Registry, sessions::Session};
use crate::{
    domain::{AttemptId, InstanceId, NodeId},
    execution::{Delivery, Observation, Receipt},
    store::ControllerStore,
};

pub(super) const CHUNK_BYTES: usize = 1024 * 1024;
pub(super) const EXECUTION_BODY_LIMIT: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Poll {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<crate::remote_volumes::Report>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_image: Option<AttemptId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_version: Option<u32>,
    pub session: Session,
    pub receipt: Option<Receipt>,
    pub observation: Option<Observation>,
    pub image: Option<InstanceId>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ObservationAck {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub sequence: NonZeroU64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Polled {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_networks: Option<Vec<crate::private_network::Network>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<crate::remote_volumes::Snapshot>,
    pub session: Session,
    pub acknowledged: Option<ObservationAck>,
    pub delivery: Option<Delivery>,
    pub image: Option<Image>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Image {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management: Option<AttemptId>,
    pub instance: InstanceId,
    pub id: String,
    pub manifest: Vec<u8>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Asset {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management: Option<AttemptId>,
    pub session: Session,
    pub instance: InstanceId,
    pub image: String,
    pub digest: String,
    pub offset: u64,
}
pub(crate) enum Request {
    Egress {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
        credential: bool,
    },
    WorkspaceData {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
    },
    WorkspaceDataCheck {
        peer: String,
        source: crate::workspace::data::Source,
        node: NodeId,
    },
    PrivateServices {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
    },
    SecretEnvironment {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
    },
    Guest {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
    },
    DirectAttachment {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
        broker: std::sync::Arc<super::attachments::Broker>,
    },
    ProxyRoutes {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
        closing: bool,
    },
    AttachmentCheck {
        target: super::attachments::Target,
        access: super::attachments::Access,
    },
    Poll {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
    },
    Asset {
        peer: String,
        epoch: NonZeroU64,
        body: Vec<u8>,
    },
}

pub(crate) fn require_worker(root: &Path, node: NodeId) -> io::Result<()> {
    require_capability(root, node, false)
}

fn management_grant(
    store: &ControllerStore,
    node: NodeId,
    id: AttemptId,
) -> io::Result<crate::store::ManagementLease> {
    let lease = store.management_lease(id).map_err(|error| {
        if matches!(error, crate::store::StoreError::NotFound { .. }) {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "management artifact has no accepted grant",
            )
        } else {
            controller_error(error)
        }
    })?;
    if lease.node != node
        || lease.intent.desired != crate::remote_management::Desired::Open
        || crate::host::unix_millis()? >= lease.intent.expires_ms
        || lease.state.terminated()
        || !store.management_accepted(id).map_err(controller_error)?
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "management artifact requires a live accepted grant",
        ));
    }
    Ok(lease)
}

pub(crate) fn require_job_worker(root: &Path, node: NodeId) -> io::Result<()> {
    require_capability(root, node, true)
}

pub(crate) fn require_secret_worker(root: &Path, node: NodeId) -> io::Result<()> {
    require_worker(root, node)?;
    let identity: Identity = super::private_read(&root.join("cluster/identity.json"))?;
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let capable: bool = registry.connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_sessions WHERE node=?1 AND EXISTS(SELECT 1 FROM json_each(json_extract(record,'$.phase.last.report.capabilities')) WHERE value='secret_environment'))",
        [node.to_string()], |row|row.get(0)
    ).map_err(io::Error::other)?;
    if !capable {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "target worker does not support managed secret environments",
        ));
    }
    Ok(())
}

fn require_capability(root: &Path, node: NodeId, job: bool) -> io::Result<()> {
    let identity: Identity = super::private_read(&root.join("cluster/identity.json"))?;
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let allowed: bool = registry
        .connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM nodes WHERE id=?1 AND role='worker' AND revoked=0)",
            [node.to_string()],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    let capable:bool=registry.connection.query_row("SELECT EXISTS(SELECT 1 FROM worker_sessions WHERE node=?1 AND EXISTS(SELECT 1 FROM json_each(json_extract(record,'$.phase.last.report.capabilities')) WHERE value='execution') AND (?2=0 OR json_extract(record,'$.phase.last.report.scheduling.jobs_version')=?3))",rusqlite::params![node.to_string(),job,versions::CLUSTER],|r|r.get(0)).map_err(io::Error::other)?;
    if !allowed || !capable {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            if job {
                "job retry requires an enrolled active worker with finite-job support"
            } else {
                "target requires an enrolled active worker running the execution-capable agent"
            },
        ));
    }
    Ok(())
}

pub(crate) fn worker_inventory(root: &Path) -> io::Result<Option<(u64, Vec<super::Node>)>> {
    let path = root.join("cluster/identity.json");
    if !path.try_exists()? {
        return Ok(None);
    }
    let identity: Identity = super::private_read(&path)?;
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let generation: i64 = registry
        .connection
        .query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    let generation = u64::try_from(generation).map_err(io::Error::other)?;
    let epoch = NonZeroU64::new(generation)
        .ok_or_else(|| io::Error::other("cluster listener has no accepted incarnation"))?;
    let nodes = registry.nodes(epoch, crate::host::boot_time()?.millis)?;
    Ok(Some((generation, nodes)))
}

pub(crate) fn placement_candidates(
    root: &Path,
    labels: &std::collections::BTreeMap<String, String>,
) -> io::Result<Vec<crate::placement::Candidate>> {
    let (_, nodes) = worker_inventory(root)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "cluster placement requires cell cluster init and an enrolled online worker",
        )
    })?;
    Ok(nodes
        .into_iter()
        .filter_map(|node| {
            if node.role != super::Role::Worker || node.availability != super::Availability::Online
            {
                return None;
            }
            let report = node.report?;
            crate::placement::labels_match(labels, &report).then_some(crate::placement::Candidate {
                node: node.id,
                report,
            })
        })
        .collect())
}

pub(crate) fn execute(
    root: &Path,
    store: &mut ControllerStore,
    request: Request,
    secret_key: Option<&crate::secrets::HostKey>,
) -> io::Result<Vec<u8>> {
    let identity: Identity = super::private_read(&root.join("cluster/identity.json"))?;
    let mut registry = Registry::open(&root.join("cluster"), &identity)?;
    match request {
        Request::Egress {
            peer,
            epoch,
            body,
            credential,
        } => super::egress::execute(
            store,
            &mut registry,
            &peer,
            epoch,
            &body,
            credential,
            secret_key,
        ),
        Request::WorkspaceData { peer, epoch, body } => {
            let (plan, _, _) =
                super::workspaces::execute(root, store, &mut registry, &peer, epoch, &body)?;
            Ok(plan)
        }
        Request::WorkspaceDataCheck { peer, source, node } => {
            if registry.authenticate(&peer, super::now()?)?.node != node {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "workspace source credential changed its node",
                ));
            }
            crate::workspace::data::authorize(store, source, Some(node), false)?;
            Ok(Vec::new())
        }
        Request::PrivateServices { peer, epoch, body } => {
            super::private_services::execute(root, store, &mut registry, &peer, epoch, &body)
        }
        Request::Guest { peer, epoch, body } => {
            let request: super::guest::Request = serde_json::from_slice(&body).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid guest request")
            })?;
            registry.with_execution(&peer, request.session, epoch, |_| {
                let reply = crate::guest::execute(
                    root,
                    store,
                    Some(request.session.node),
                    &request.call,
                    crate::host::unix_millis()?,
                )
                .map_err(|error| match error {
                    crate::runs::RunError::Store(error) => controller_error(error),
                    crate::runs::RunError::Io(error) => error,
                })?;
                serde_json::to_vec(&reply).map_err(io::Error::other)
            })
        }
        Request::SecretEnvironment { peer, epoch, body } => {
            let request: super::secret_environment::Request = serde_json::from_slice(&body)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid secret environment request",
                    )
                })?;
            registry.with_execution(&peer, request.session, epoch, |report| {
                if !report.has(Capability::SecretEnvironment) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "worker has no managed environment capability",
                    ));
                }
                let instance = store
                    .secret_execution_instance(
                        request.session.node,
                        request.instance,
                        request.attempt,
                        request.command,
                    )
                    .map_err(controller_error)?;
                let environment = store
                    .resolve_secret_environment(
                        secret_key,
                        &instance.spec.secret_environment,
                        &instance.spec.env,
                        &instance.spec.argv,
                        &instance.spec.process,
                    )
                    .map_err(controller_error)?;
                crate::secrets::encode_launch_environment(
                    instance.id,
                    instance.attempt,
                    &environment,
                )
            })
        }
        Request::DirectAttachment {
            peer,
            epoch,
            body,
            broker,
        } => {
            use super::attachments::{self, direct};
            let request: direct::Request =
                serde_json::from_slice(&body).map_err(io::Error::other)?;
            let (target, access, plan) =
                registry.with_execution(&peer, request.session, epoch, |_| {
                    broker.direct_target(&request)
                })?;
            registry.with_attachment_execution(
                &peer,
                request.session,
                epoch,
                if matches!(request.action, direct::Action::Close) {
                    None
                } else {
                    Some(&plan)
                },
                |report| {
                    if !report.has(Capability::DirectAttachments) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "worker does not advertise direct attachments",
                        ));
                    }
                    let ready = if matches!(request.action, direct::Action::Close) {
                        true
                    } else {
                        attachments::ready(store, &target, access)?
                    };
                    serde_json::to_vec(&broker.direct_apply(&request, ready)?)
                        .map_err(io::Error::other)
                },
            )
        }
        Request::ProxyRoutes {
            peer,
            epoch,
            body,
            closing,
        } => {
            super::proxy::routes::execute(root, store, &mut registry, &peer, epoch, &body, closing)
        }
        Request::AttachmentCheck { target, access } => {
            super::attachments::check(store, &target, access)?;
            Ok(Vec::new())
        }
        Request::Poll { peer, epoch, body } => {
            let request: Poll = serde_json::from_slice(&body).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid execution poll")
            })?;
            registry.with_execution(&peer, request.session, epoch, |report| {
                let volumes = if let Some(facts) = &request.volumes {
                    if !report.has(Capability::RemoteVolumes) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "worker has no volume capability",
                        ));
                    }
                    let snapshot = store
                        .volume_snapshot(identity.info.id, request.session.node)
                        .map_err(controller_error)?;
                    store
                        .observe_volumes(&snapshot, facts)
                        .map_err(controller_error)?;
                    let snapshot = store
                        .volume_snapshot(identity.info.id, request.session.node)
                        .map_err(controller_error)?;
                    (facts.digest.as_deref()
                        != Some(crate::remote_volumes::digest(&snapshot)?.as_str()))
                    .then_some(snapshot)
                } else {
                    None
                };
                let delivery = store
                    .worker_command(
                        request.session.node,
                        request.receipt.as_ref(),
                        request.history_version == Some(versions::CLUSTER),
                    )
                    .map_err(controller_error)?;
                let acknowledged = if let Some(observation) = request.observation {
                    store
                        .worker_observation(request.session.node, &observation)
                        .map_err(controller_error)?;
                    Some(ObservationAck {
                        instance: observation.instance.id,
                        attempt: observation.instance.attempt,
                        sequence: observation.sequence,
                    })
                } else {
                    None
                };
                let image_id = request.image.or_else(|| {
                    delivery
                        .as_ref()
                        .filter(|d| d.instance.desired == crate::domain::DesiredState::Running)
                        .map(|d| d.instance.id)
                });
                if request.management_image.is_some() && request.image.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "image poll selects two roles",
                    ));
                }
                let image = if let Some(id) = request.management_image {
                    if !report.has(Capability::Management) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "worker has no management image capability",
                        ));
                    }
                    let lease = management_grant(store, request.session.node, id)?;
                    let image = lease.intent.runtime_image.ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "management grant has no runtime variant",
                        )
                    })?;
                    Some(Image {
                        management: Some(id),
                        instance: lease.intent.instance,
                        manifest: std::fs::read(
                            root.join("images").join(&image).join("prepared.json"),
                        )?,
                        id: image,
                    })
                } else if let Some(id) = image_id {
                    let instance = store.get(&id.to_string()).map_err(controller_error)?;
                    if instance.worker != Some(request.session.node) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "image request belongs to another worker",
                        ));
                    }
                    if instance.desired == crate::domain::DesiredState::Running {
                        Some(Image {
                            management: None,
                            instance: id,
                            id: instance.spec.image.clone(),
                            manifest: std::fs::read(
                                root.join("images")
                                    .join(&instance.spec.image)
                                    .join("prepared.json"),
                            )?,
                        })
                    } else {
                        None
                    }
                } else {
                    None
                };
                let delivery = delivery.map(|command| Delivery {
                    cluster: identity.info.id,
                    node: request.session.node,
                    agent: request.session.agent,
                    controller_epoch: epoch,
                    command,
                });
                serde_json::to_vec(&Polled {
                    private_networks: (report.has(Capability::PrivateNetworks))
                        .then(|| store.private_networks().map_err(controller_error))
                        .transpose()?,
                    volumes,
                    session: request.session,
                    acknowledged,
                    delivery,
                    image,
                })
                .map_err(io::Error::other)
            })
        }
        Request::Asset { peer, epoch, body } => {
            let request: Asset = serde_json::from_slice(&body).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid artifact request")
            })?;
            registry.with_execution(&peer, request.session, epoch, |report| {
                let allowed_image = if let Some(id) = request.management {
                    if !report.has(Capability::Management) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "worker has no management artifact capability",
                        ));
                    }
                    let lease = management_grant(store, request.session.node, id)?;
                    if lease.intent.instance != request.instance {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "management artifact belongs to another instance",
                        ));
                    }
                    lease.intent.runtime_image
                } else {
                    Some(
                        store
                            .get(&request.instance.to_string())
                            .map_err(controller_error)?
                            .spec
                            .image,
                    )
                };
                let instance = store
                    .get(&request.instance.to_string())
                    .map_err(controller_error)?;
                if instance.worker != Some(request.session.node)
                    || allowed_image.as_deref() != Some(request.image.as_str())
                    || !crate::image::valid_content_id(&request.digest)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "artifact does not belong to an assigned worker image",
                    ));
                }
                let path = root
                    .join("images")
                    .join(&request.image)
                    .join("prepared.json");
                let manifest = std::fs::read(&path)?;
                let objects = crate::image::transfer_objects(&request.image, &manifest)
                    .map_err(io::Error::other)?;
                let object = objects
                    .iter()
                    .find(|o| o.digest.hex() == request.digest)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "artifact is outside the assigned image",
                        )
                    })?;
                if request.offset >= object.bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "artifact offset exceeds content",
                    ));
                }
                let mut file = File::open(
                    path.parent()
                        .ok_or_else(|| io::Error::other("image has no directory"))?
                        .join(&request.digest),
                )?;
                if file.metadata()?.len() != object.bytes {
                    return Err(io::Error::other(
                        "cached artifact length differs from its manifest",
                    ));
                }
                file.seek(SeekFrom::Start(request.offset))?;
                let mut bytes = Vec::with_capacity(CHUNK_BYTES);
                file.take(CHUNK_BYTES as u64).read_to_end(&mut bytes)?;
                Ok(bytes)
            })
        }
    }
}

fn controller_error(error: crate::store::StoreError) -> io::Error {
    crate::error::BoundaryError::from(error).into_io()
}
