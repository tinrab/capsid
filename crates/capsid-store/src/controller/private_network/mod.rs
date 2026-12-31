use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
    num::NonZeroU16,
};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, EgressPolicy, Instance, InstanceId, Launch, LedgerId, Name, NetworkId, NodeId,
    ObservedState, ProjectId, RequestId, RevisionId, ServiceId, Valid,
    cluster::Labels,
    ledger::{Ledger, Writer},
    load::Wakes,
    private_network::{
        self, Attachment, Backend, CallRoute, Canary, ConnectionStatus, Denial, DnsLabel, Endpoint,
        HolderView, Identity, Inspection, Member, Network, NetworkSpec, NetworkTarget,
        ReplicaState, ReplicaView, Routes, ServeRoute, Service, ServicePort, ServiceSource,
        ServiceView,
    },
    project::Limit,
    publication::Split,
    time::UnixMillis,
    workload::{HandoverStage, Lifecycle, Replica, State, UpdatePhase, UpdateStatus, Workload},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, durables, faults, ledgers,
        projects::{self, path_ids, quota},
    },
    conversion::to_u16,
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const WORKLOAD_OWNER: &str = "
    SELECT w.record, i.creation_request FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workload_records w ON w.id = l.workload
    WHERE i.id = ?1";

const COUNT_ATTACHED_INSTANCES: &str = "
    SELECT COUNT(*) FROM instances
    WHERE json_extract(record, '$.spec.private_network.network') = ?1
        AND state <> 'removed'";

const COUNT_PENDING_RUNS: &str = "
    SELECT COUNT(*) FROM run_intents
    WHERE json_extract(record, '$.run.private_network.network') = ?1
        AND json_extract(record, '$.state.kind') = 'pending'";

const COUNT_WORKLOAD_DECLARATIONS: &str = "
    SELECT COUNT(*) FROM workload_revisions r
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
        AND json_extract(r.record, '$.spec.private_network.network') = ?1";

const LIST_PRIVATE_NETWORKS: &str = concat!(
    "
    SELECT record FROM private_networks
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY name"
);

const INSERT_PRIVATE_NETWORK: &str = "
    INSERT INTO private_networks (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const RELEASE_NAME: &str = "UPDATE private_networks SET name = NULL WHERE id = ?1";

const UPDATE_PRIVATE_NETWORK: &str = "UPDATE private_networks SET record = ?2 WHERE id = ?1";

// The live networks that import a service of the network ?1, by path.
const LIST_IMPORTERS: &str = "
    SELECT p.path || '/' || n.name FROM private_networks n
    JOIN projects p ON p.id = n.project
    WHERE n.name IS NOT NULL AND EXISTS (
        SELECT 1 FROM json_each(n.record, '$.services') s
        WHERE json_extract(s.value, '$.source.network') = ?1)
    ORDER BY p.path, n.name";

const ADDRESS_IS_TAKEN: &str = "
    SELECT EXISTS(SELECT 1 FROM instances
        WHERE json_extract(record, '$.private_address') = ?1 AND state <> 'removed')";

named::named!(Network {
    id: NetworkId,
    resource: PrivateNetwork,
    table: "private_networks",
    held
});

// What an instance is to the callers of its services.
#[derive(Clone)]
struct PrivateRole {
    // `None` for one whose workload doesn't run, and for a publisher, which has
    // no part in private networks.
    state: Option<ReplicaState>,

    // The workload the instance is a replica of, for callers rules.
    workload: Option<Name>,

    ordinal: Option<u16>,

    // The serving replica's revision, and the split its workload's update
    // routes connections by.
    revision: Option<RevisionId>,

    split: Option<Split>,
}

impl PrivateRole {
    // An instance that is no replica.
    fn alone(state: Option<ReplicaState>) -> Self {
        Self {
            state,
            workload: None,
            ordinal: None,
            revision: None,
            split: None,
        }
    }
}

// What `instance`, which `request` launched, is to `replica`. A replica that
// is being replaced has two instances until the old one has stopped.
pub(crate) fn part(
    replica: &Replica,
    instance: InstanceId,
    request: RequestId,
) -> Option<ReplicaState> {
    if replica.state == (State::Bound { instance }) {
        return Some(ReplicaState::Serving);
    }

    if replica.run_request == request {
        return Some(if replica.state == State::Pending {
            ReplicaState::Starting
        } else {
            ReplicaState::Stopping
        });
    }

    let rollout = replica.rollout.as_ref()?;
    if rollout.selection.run_request == request {
        return Some(match rollout.phase {
            UpdatePhase::Preparing { .. } | UpdatePhase::Starting { .. } => ReplicaState::Starting,
            _ => ReplicaState::Stopping,
        });
    }

    (rollout.previous.run_request == request).then_some(ReplicaState::Stopping)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    spec: NetworkSpec,

    network: Network,
}

pub(crate) fn validate_attachment(
    connection: &Connection,
    project: ProjectId,
    attachment: Option<&Attachment>,
) -> Result<()> {
    if let Some(attachment) = attachment {
        named::find_named::<Network>(connection, Scope::Project(project), attachment.network)?
            .validate_attachment(attachment)?;
    }
    Ok(())
}

// The canaries among `backends` and their share, from the first backend
// whose workload's update splits its traffic.
fn canary(backends: &[&Party]) -> Option<Canary> {
    let split = backends.iter().find_map(|backend| backend.role.split)?;
    Some(Canary {
        percent: split.percent,
        backends: backends
            .iter()
            .filter(|backend| backend.role.revision == Some(split.revision))
            .map(|backend| backend.instance.id)
            .collect(),
    })
}

// The writer holding each ledger's claim.
type Holders = BTreeMap<LedgerId, Writer>;

// An instance attached to a private network, with what it may do there. Every
// decision about a private connection goes through these checks, whether the
// controller makes it or compiles it into a worker's routes.
struct Party {
    instance: Instance,

    role: PrivateRole,
}

// Why a ready backend refuses a caller.
#[derive(Clone, Copy)]
enum Refusal {
    BroaderEgress,
    NotACaller,
}

impl Refusal {
    fn denial(self) -> Denial {
        match self {
            Self::BroaderEgress => Denial::BroaderEgress,
            Self::NotACaller => Denial::NotACaller,
        }
    }
}

impl Party {
    fn attachment(&self) -> Option<&Attachment> {
        self.instance.spec.private_network.as_ref()
    }

    // A caller may connect once its application runs, or before its first
    // application observation reaches the controller, as a job may; stopped and
    // unknown attempts may not. A replica that is being replaced may, since it
    // has calls to finish and state to hand over.
    fn calling(&self) -> bool {
        let pending = self.instance.desired == DesiredState::Running
            && matches!(self.instance.observed, ObservedState::Pending { .. });
        self.role.state.is_some() && (private_network::active(&self.instance) || pending)
    }

    // Whether calls to its own address may reach it, whether it is ready or not.
    fn running(&self) -> bool {
        private_network::active(&self.instance) && self.role.state.is_some()
    }

    // Whether it takes the calls to the service's address and its number's.
    fn serving(&self) -> bool {
        self.instance.serves_traffic() && self.role.state == Some(ReplicaState::Serving)
    }

    // Whether the holder name of a service that follows `ledger` leads here.
    // The claim says who holds it, so its place in an update doesn't matter.
    fn holding(&self, ledger: Option<LedgerId>, holders: &Holders) -> bool {
        let claimed = Writer::Attempt {
            instance: self.instance.id,
            attempt: self.instance.attempt,
        };
        self.running()
            && self.instance.serves_traffic()
            && ledger.is_some_and(|ledger| holders.get(&ledger) == Some(&claimed))
    }

    fn state(&self) -> Option<ReplicaState> {
        // While others take its shards, it serves as before.
        let told = self
            .instance
            .handover
            .is_some_and(|handover| handover.stage != HandoverStage::Shards);
        if told {
            return Some(ReplicaState::Stopping);
        }
        self.role.state
    }

    // A sandbox that is no replica and wakes for a call. A replica wakes by its
    // workload.
    fn wakeable(&self) -> Option<Wakeable> {
        let attachment = self.attachment()?;
        let wakes = self.role.workload.is_none()
            && self.role.state.is_some()
            && !attachment.provide.is_empty()
            && self.instance.holds_calls();
        wakes.then(|| Wakeable {
            wakes: Wakes::Instance(self.instance.id),
            sleeping: Vec::new(),
            egress: self.instance.spec.egress,
            attachment: attachment.clone(),
        })
    }

    fn provides(&self, network: NetworkId, binding: &ServicePort) -> bool {
        self.attachment().is_some_and(|attachment| {
            attachment.network == network && attachment.provide.contains(binding)
        })
    }

    // Who this is to a backend that sees its project as `project`, or to one
    // of the same project.
    fn identity(&self, project: Option<String>) -> Identity {
        Identity {
            project,
            instance: self.instance.spec.name.clone(),
            workload: self.role.workload.clone(),
        }
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint {
            instance: self.instance.id,
            attempt: self.instance.attempt,
            node: self.instance.worker,
        }
    }
}

fn refusal(
    caller: &Party,
    egress: &EgressPolicy,
    attachment: Option<&Attachment>,
) -> Option<Refusal> {
    if !caller.instance.spec.egress.covers(egress) {
        return Some(Refusal::BroaderEgress);
    }

    let admits = attachment.is_some_and(|attachment| attachment.admits(&caller.identity(None)));
    (!admits).then_some(Refusal::NotACaller)
}

// A workload that gets a replica when a call finds none, or a sandbox that
// wakes. A workload may have no replica to ask who may call it, so its template
// answers.
struct Wakeable {
    wakes: Wakes,

    sleeping: Vec<u16>,

    egress: EgressPolicy,

    attachment: Attachment,
}

impl Wakeable {
    fn admits(&self, caller: &Party, serving: Serving, binding: &ServicePort) -> bool {
        self.attachment.network == serving.network
            && self.attachment.provide.contains(binding)
            && serving
                .refusal(caller, &self.egress, Some(&self.attachment))
                .is_none()
    }
}

// Whose providers serve calls to a service of a network: the network's own,
// or for an imported service, those of the network above that it imports
// from, while that network still shares it.
#[derive(Clone, Copy)]
struct Serving {
    network: NetworkId,

    service: ServiceId,

    imported: bool,
}

impl Serving {
    // `None` for an imported service that its network no longer shares.
    fn of(
        networks: &BTreeMap<NetworkId, Network>,
        network: &Network,
        binding: &ServicePort,
    ) -> Option<Self> {
        let service = network.service(binding).ok()?;
        let Some(source) = &service.source else {
            return Some(Self {
                network: network.id,
                service: service.id,
                imported: false,
            });
        };
        let above = networks
            .get(&source.network)
            .filter(|above| above.shared.contains(&source.import.service))?;
        Some(Self {
            network: above.id,
            service: above.service(binding).ok()?.id,
            imported: true,
        })
    }

    // Why a backend with `egress` and `attachment` refuses `caller`. A shared
    // service admits its importers by the share; its callers list names only
    // callers of its own network.
    fn refusal(
        self,
        caller: &Party,
        egress: &EgressPolicy,
        attachment: Option<&Attachment>,
    ) -> Option<Refusal> {
        if self.imported {
            return (!caller.instance.spec.egress.covers(egress)).then_some(Refusal::BroaderEgress);
        }

        refusal(caller, egress, attachment)
    }

    fn admits(self, backend: &Party, caller: &Party) -> bool {
        self.refusal(caller, &backend.instance.spec.egress, backend.attachment())
            .is_none()
    }
}

// The backends that admit `caller`, and why the first of the others refused it.
fn admitted<'a>(
    caller: &Party,
    serving: Serving,
    backends: impl Iterator<Item = &'a Party>,
) -> (Vec<&'a Party>, Option<Refusal>) {
    let mut refusal = None;
    let mut admitted = Vec::new();
    for backend in backends {
        match serving.refusal(caller, &backend.instance.spec.egress, backend.attachment()) {
            Some(reason) => {
                refusal.get_or_insert(reason);
            }
            None => admitted.push(backend),
        }
    }
    (admitted, refusal)
}

impl ControllerStore {
    fn private_role(&self, instance: &Instance) -> Result<PrivateRole> {
        let owner: Option<(String, RequestId)> =
            records::row(&self.connection, WORKLOAD_OWNER, [instance.id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        let Some((record, request)) = owner else {
            let serves = instance.publisher.is_none();
            return Ok(PrivateRole::alone(serves.then_some(ReplicaState::Serving)));
        };
        let workload: Workload = records::decode(&record)?;
        if workload.state != Lifecycle::Active {
            return Ok(PrivateRole::alone(None));
        }

        let found = workload
            .replicas
            .iter()
            .find_map(|replica| part(replica, instance.id, request).map(|state| (replica, state)));
        let Some((replica, state)) = found else {
            return Ok(PrivateRole::alone(None));
        };
        let serving = state == ReplicaState::Serving;
        Ok(PrivateRole {
            state: Some(state),
            ordinal: Some(replica.ordinal),
            revision: serving.then_some(replica.revision),
            split: workload
                .update_status
                .as_ref()
                .and_then(UpdateStatus::split)
                .filter(|_| serving),
            workload: Some(workload.name),
        })
    }

    fn party(&self, instance: Instance) -> Result<Party> {
        Ok(Party {
            role: self.private_role(&instance)?,
            instance,
        })
    }

    // Every attached instance that is not removed, in a stable order, in
    // every project, since a backend of an imported service is in another.
    fn parties(&self) -> Result<Vec<Party>> {
        let mut instances = self.list_all_instances()?;
        instances.sort_by_key(|instance| instance.id);
        instances
            .into_iter()
            .filter(|instance| {
                instance.spec.private_network.is_some()
                    && instance.observed != ObservedState::Removed
            })
            .map(|instance| self.party(instance))
            .collect()
    }

    // Every project's networks, since an imported service is in another.
    fn networks(&self) -> Result<BTreeMap<NetworkId, Network>> {
        let networks: Vec<Network> =
            records::list(&self.connection, LIST_PRIVATE_NETWORKS, [Scope::All.glob()])?;
        Ok(networks
            .into_iter()
            .map(|network| (network.id, network))
            .collect())
    }

    pub fn inspect_private_network(
        &self,
        target: impl Into<Target<NetworkId>>,
    ) -> Result<Inspection> {
        // The methods below read through `self.connection`, which this covers.
        let _snapshot = self.connection.snapshot()?;
        let network = self.find_private_network(target)?;
        let networks = self.networks()?;
        let parties = self.parties()?;
        let members = parties
            .iter()
            .filter_map(|member| {
                let attachment = member
                    .attachment()
                    .filter(|attachment| attachment.network == network.id)?;
                let active = member.running();
                let connections = attachment
                    .allow
                    .iter()
                    .map(|destination| {
                        let serving = Serving::of(&networks, &network, destination);
                        let (backends, refusal) = match serving {
                            Some(serving) => admitted(
                                member,
                                serving,
                                parties.iter().filter(|backend| {
                                    backend.serving()
                                        && backend.provides(serving.network, destination)
                                }),
                            ),
                            None => (Vec::new(), None),
                        };
                        let ready_backends: Vec<_> =
                            backends.iter().map(|backend| backend.instance.id).collect();
                        let denial = if !active {
                            Some(Denial::CallerInactive)
                        } else if serving.is_none() {
                            Some(Denial::NotShared)
                        } else if ready_backends.is_empty() {
                            Some(refusal.map_or(Denial::NoReadyBackend, Refusal::denial))
                        } else {
                            None
                        };
                        ConnectionStatus {
                            destination: destination.clone(),
                            ready_backends,
                            denial,
                        }
                    })
                    .collect();
                Some(Member {
                    instance: member.instance.id,
                    name: member.instance.spec.name.to_string(),
                    attempt: member.instance.attempt,
                    worker: member.instance.worker,
                    active,
                    ready: member.serving(),
                    attachment: attachment.clone(),
                    ordinal: member.role.ordinal,
                    address: member.instance.private_address,
                    denial: if !active {
                        Some(Denial::CallerInactive)
                    } else if attachment.allow.is_empty() {
                        Some(Denial::NoServicePermission)
                    } else {
                        None
                    },
                    connections,
                })
            })
            .collect();
        Ok(Inspection { network, members })
    }

    // The private service `name` as the instance `caller` sees it, by the
    // same checks as its routes; a service the caller may not use reads as
    // missing.
    // `labels` are those of each worker that programs may see.
    pub fn private_service_view(
        &self,
        caller: InstanceId,
        name: &str,
        labels: &BTreeMap<NodeId, Labels>,
    ) -> Result<ServiceView> {
        let missing = || StoreError::missing(Resource::PrivateService, name.to_owned());
        // The methods below read through `self.connection`, which this covers.
        let _snapshot = self.connection.snapshot()?;
        let caller = self.party(self.find_instance(caller)?)?;
        let attachment = caller.attachment().ok_or_else(missing)?;
        let network = self.find_private_network(attachment.network)?;
        let service = network
            .services
            .iter()
            .find(|service| service.name.as_str() == name)
            .ok_or_else(missing)?;
        let bindings: Vec<ServicePort> = attachment
            .allow
            .iter()
            .filter(|binding| binding.service == service.name)
            .cloned()
            .collect();
        if bindings.is_empty() {
            return Err(missing());
        }

        let networks = self.networks()?;
        let parties = self.parties()?;
        let holders = ledgers::holders(&self.connection)?;
        let backends: Vec<&Party> = parties
            .iter()
            .filter(|backend| {
                backend.running()
                    && bindings.iter().any(|binding| {
                        Serving::of(&networks, &network, binding).is_some_and(|serving| {
                            backend.provides(serving.network, binding)
                                && serving.admits(backend, &caller)
                        })
                    })
            })
            .collect();
        let ready = backends.iter().filter(|backend| backend.serving()).count();
        let mut replicas: Vec<ReplicaView> = backends
            .iter()
            .filter_map(|backend| {
                Some(ReplicaView {
                    ordinal: backend.role.ordinal,
                    address: backend.instance.private_address?,
                    state: backend.state()?,
                    ready: backend.instance.serves_traffic(),
                    labels: labels
                        .get(&backend.instance.worker)
                        .cloned()
                        .unwrap_or_default(),
                })
            })
            .collect();
        replicas.sort_by_key(|replica| (replica.ordinal, replica.state, replica.address));
        let holder = service.holder.map(|ledger| HolderView {
            address: private_network::of_holder(service.address),
            replica: backends
                .iter()
                .find(|backend| backend.holding(Some(ledger), &holders))
                .and_then(|backend| backend.instance.private_address),
        });
        let wakes = ready == 0
            && self.wakeable(&parties)?.iter().any(|service| {
                bindings.iter().any(|binding| {
                    Serving::of(&networks, &network, binding)
                        .is_some_and(|serving| service.admits(&caller, serving, binding))
                })
            });
        let mut view = ServiceView {
            name: service.name.clone(),
            address: service.address,
            ports: bindings.iter().map(|binding| binding.port).collect(),
            ready: to_u16(ready, "ready service instances")?,
            wakes,
            replicas,
            holder,
            version: String::new(),
        };
        view.version = ContentDigest::of(records::encode(&view)?.as_bytes()).to_string();
        Ok(view)
    }

    // The path of the caller's project from the backend's down, or `None` if
    // both are of one project. Importers are always below the backend.
    fn seen_from(&self, backend: &Party, caller: &Party) -> Result<Option<String>> {
        let (from, project) = (backend.instance.project, caller.instance.project);
        if from == project {
            return Ok(None);
        }

        let home = projects::find(&self.connection, from)?.path;
        let path = projects::find(&self.connection, project)?.path;
        projects::shown(&path, Some(&home))
            .map(Some)
            .ok_or_else(|| {
                StoreError::corrupt(format!(
                    "project {path} calls a service of {home}, which is not above it"
                ))
            })
    }

    fn wakeable(&self, parties: &[Party]) -> Result<Vec<Wakeable>> {
        let mut wakeable: Vec<Wakeable> = parties.iter().filter_map(Party::wakeable).collect();
        for workload in self.list_workloads()? {
            if workload.state != Lifecycle::Active {
                continue;
            }

            let revision = self.find_workload_revision(workload.revision)?;
            if !revision.spec.provides_privately() {
                continue;
            }

            let admission = self.admission(&workload)?;
            let launch = revision.spec.launch;
            if let Some(attachment) = launch.private_attachment()?
                && admission.hold
                && !admission.full
            {
                wakeable.push(Wakeable {
                    wakes: Wakes::Workload(workload.id),
                    sleeping: self.sleeping_ordinals(&workload)?,
                    egress: launch.egress.policy()?,
                    attachment,
                });
            }
        }
        Ok(wakeable)
    }

    // A worker's routes: for each caller on it, the backends of each service it
    // allows, for each backend on it, the callers of each service it provides,
    // and the durable shards it owns or keeps.
    pub fn private_routes(&self, node: NodeId) -> Result<Routes> {
        // The methods below read through `self.connection`, which this covers.
        let _snapshot = self.connection.snapshot()?;
        let parties = self.parties()?;
        let networks = self.networks()?;
        let wakeable = self.wakeable(&parties)?;
        let holders = ledgers::holders(&self.connection)?;
        let local = |party: &&Party| party.instance.worker == node;
        let mut routes = Routes::default();
        for caller in parties.iter().filter(local).filter(|party| party.calling()) {
            let Some(attachment) = caller.attachment() else {
                continue;
            };
            let endpoint = caller.endpoint();
            let Some(network) = networks.get(&attachment.network) else {
                continue;
            };
            for binding in &attachment.allow {
                let Ok(service) = network.service(binding) else {
                    continue;
                };
                // An unshared import keeps its address, which reaches nothing.
                let serving = Serving::of(&networks, network, binding);
                let reached: Vec<&Party> = serving.map_or_else(Vec::new, |serving| {
                    parties
                        .iter()
                        .filter(|backend| {
                            backend.running()
                                && backend.provides(serving.network, binding)
                                && serving.admits(backend, caller)
                        })
                        .collect()
                });
                let woken = serving.and_then(|serving| {
                    wakeable
                        .iter()
                        .find(|service| service.admits(caller, serving, binding))
                });
                routes.calls.push(CallRoute {
                    caller: endpoint,
                    address: service.address,
                    port: binding.port,
                    service: serving.map_or(service.id, |serving| serving.service),
                    canary: canary(&reached),
                    backends: reached
                        .iter()
                        .filter_map(|backend| {
                            Some(Backend {
                                endpoint: backend.endpoint(),
                                address: backend.instance.private_address?,
                                ordinal: backend.role.ordinal,
                                serves: backend.serving(),
                                holds: backend.holding(service.holder, &holders),
                            })
                        })
                        .collect(),
                    wakes: woken.map(|service| service.wakes),
                    sleeping: woken.map_or_else(Vec::new, |service| service.sleeping.clone()),
                });
            }
        }

        for backend in parties.iter().filter(local).filter(|party| party.running()) {
            let Some(attachment) = backend.attachment() else {
                continue;
            };
            let endpoint = backend.endpoint();
            let Some(network) = networks.get(&attachment.network) else {
                continue;
            };
            for binding in &attachment.provide {
                let Ok(service) = network.service(binding) else {
                    continue;
                };
                // Its own network's callers, and those of the networks below
                // that import the service.
                let callers: Vec<&Party> = parties
                    .iter()
                    .filter(|caller| {
                        caller.calling()
                            && caller.attachment().is_some_and(|called| {
                                called.allow.contains(binding)
                                    && networks
                                        .get(&called.network)
                                        .and_then(|own| Serving::of(&networks, own, binding))
                                        .is_some_and(|serving| {
                                            serving.network == network.id
                                                && serving.admits(backend, caller)
                                        })
                            })
                    })
                    .collect();
                let http = attachment.rules(binding);
                // Only a port with rules names its callers to the backend.
                let identities = if http.is_empty() {
                    BTreeMap::new()
                } else {
                    callers
                        .iter()
                        .map(|caller| {
                            Ok((
                                caller.instance.id,
                                caller.identity(self.seen_from(backend, caller)?),
                            ))
                        })
                        .collect::<Result<_>>()?
                };
                routes.serves.push(ServeRoute {
                    backend: endpoint,
                    serves: backend.serving(),
                    service: service.id,
                    port: binding.port,
                    callers: callers.iter().map(|caller| caller.endpoint()).collect(),
                    http,
                    identities,
                });
            }
        }

        let durables = durables::durable_routes(&self.connection, node)?;
        routes.durables = durables.routes;
        routes.removed_durables = durables.removed;
        routes.seats = durables.seats;
        routes.sleepers = self.sleeping_publishers(node)?;
        routes.ledgers = ledgers::ledger_routes(&self.connection, node)?;
        routes.faults = faults::call_faults(&self.connection, node)?;
        routes.keep_unnamed = self.held_since()?.is_some();
        Ok(routes)
    }

    pub fn find_private_network(&self, target: impl Into<Target<NetworkId>>) -> Result<Network> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn list_private_networks(&self) -> Result<Vec<Network>> {
        records::list(&self.connection, LIST_PRIVATE_NETWORKS, [self.scope.glob()])
    }

    pub(crate) fn resolve_private_network(&self, launch: &mut Launch) -> Result<()> {
        if let Some(attachment) = &mut launch.private_network
            && let NetworkTarget::Name(name) = &attachment.network
        {
            let scope = Scope::Project(self.project());
            let network: Network = named::find_named(&self.connection, scope, name.as_str())?;
            attachment.network = NetworkTarget::Id(network.id);
        }
        Ok(())
    }

    pub fn validate_private_attachment(&self, attachment: Option<&Attachment>) -> Result<()> {
        validate_attachment(&self.connection, self.project(), attachment)
    }

    pub fn create_private_network(
        &mut self,
        request: RequestId,
        spec: Valid<NetworkSpec>,
        now: UnixMillis,
    ) -> Result<Network> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        if let Some(network) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::PrivateNetwork,
            request,
            |old: Receipt| (old.spec == spec).then_some(old.network),
        )? {
            return Ok(network);
        }

        named::ensure_free::<Network>(&tx, project, spec.name.as_str())?;
        quota::admit_record(&tx, self.home, project, Limit::Networks)?;

        let network = Network {
            project,
            id: NetworkId::new(),
            name: spec.name.clone(),
            services: allocate_services(
                &spec,
                &imported(&tx, project, &spec)?,
                &holder_ledgers(&tx, project, &spec)?,
            )?,
            shared: BTreeSet::new(),
        };
        records::execute(
            &tx,
            INSERT_PRIVATE_NETWORK,
            params![
                network.id,
                project,
                spec.name.as_str(),
                records::encode(&network)?
            ],
        )?;
        let receipt = Receipt {
            spec,
            network: network.clone(),
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::PrivateNetwork,
            request,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(network)
    }

    // Lets networks in the projects below import `service`, or no longer. An
    // import that is no longer shared stays, and reaches nothing.
    pub fn share_private_service(
        &mut self,
        target: impl Into<Target<NetworkId>>,
        service: &DnsLabel,
        shared: bool,
    ) -> Result<Network> {
        let tx = self.connection.write()?;
        let mut network: Network = named::find_named(&tx, self.scope, target)?;
        let declared = network
            .services
            .iter()
            .find(|declared| declared.name == *service)
            .ok_or_else(|| StoreError::missing(Resource::PrivateService, service.to_string()))?;
        if declared.source.is_some() {
            return Err(StoreError::conflict(format!(
                "service {service} is imported; share it from the network it comes from"
            )));
        }

        if shared {
            network.shared.insert(service.clone());
        } else {
            network.shared.remove(service);
        }

        records::update(
            &tx,
            UPDATE_PRIVATE_NETWORK,
            params![network.id, records::encode(&network)?],
            Resource::PrivateNetwork,
            network.id,
        )?;
        tx.commit()?;
        Ok(network)
    }

    pub fn remove_private_network(
        &mut self,
        target: impl Into<Target<NetworkId>>,
    ) -> Result<Network> {
        let tx = self.connection.write()?;
        let network: Network = named::find_named(&tx, self.scope, target)?;
        let importers: Vec<String> = records::values(&tx, LIST_IMPORTERS, [network.id])?;
        if !importers.is_empty() {
            return Err(StoreError::conflict(format!(
                "networks below import its services: {}",
                importers.join(", ")
            )));
        }

        let attached = records::count(&tx, COUNT_ATTACHED_INSTANCES, [network.id])?;
        let pending = records::count(&tx, COUNT_PENDING_RUNS, [network.id])?;
        let declarations = records::count(&tx, COUNT_WORKLOAD_DECLARATIONS, [network.id])?;
        if attached + pending + declarations != 0 {
            return Err(StoreError::conflict(
                "private network is still referenced by a retained instance, pending run, or workload",
            ));
        }

        records::update(
            &tx,
            RELEASE_NAME,
            [network.id],
            Resource::PrivateNetwork,
            network.id,
        )?;
        tx.commit()?;
        Ok(network)
    }
}

// The address in private networks of an instance that provides a service.
pub(crate) fn own_address(
    connection: &Connection,
    instance: InstanceId,
    attachment: Option<&Attachment>,
) -> Result<Option<Ipv4Addr>> {
    if attachment.is_none_or(|attachment| attachment.provide.is_empty()) {
        return Ok(None);
    }

    for address in private_network::of_instance(instance) {
        if !records::exists(connection, ADDRESS_IS_TAKEN, [address.to_string()])? {
            return Ok(Some(address));
        }
    }
    Err(StoreError::quota_exceeded(
        "every address for instances that provide private services is taken",
    ))
}

// A service a network imports, as its source network declares it.
struct Imported {
    source: ServiceSource,

    ports: Vec<NonZeroU16>,

    holder: Option<LedgerId>,
}

// The ledger each holder name of `spec` follows, in the network's project.
fn holder_ledgers(
    connection: &Connection,
    project: ProjectId,
    spec: &NetworkSpec,
) -> Result<BTreeMap<DnsLabel, LedgerId>> {
    spec.holders
        .iter()
        .map(|(service, name)| {
            let ledger: Ledger =
                named::find_named(connection, Scope::Project(project), name.as_str())?;
            Ok((service.clone(), ledger.id))
        })
        .collect()
}

// The services `spec` imports, each from the nearest network of its name in
// a project above that shares it.
fn imported(
    connection: &Connection,
    project: ProjectId,
    spec: &NetworkSpec,
) -> Result<Vec<Imported>> {
    let path = path_ids(connection, project)?;
    let above = path.split_last().map_or(&[][..], |(_, above)| above);
    spec.imports
        .iter()
        .map(|import| {
            for level in above.iter().rev() {
                let found: Option<Network> = named::get_named(
                    connection,
                    Scope::Project(*level),
                    &Target::Name(import.network.to_string()),
                )?;
                let Some(network) =
                    found.filter(|network| network.shared.contains(&import.service))
                else {
                    continue;
                };
                let service = network
                    .services
                    .iter()
                    .find(|service| service.name == import.service)
                    .ok_or_else(|| {
                        StoreError::corrupt("a shared private service is not declared")
                    })?;
                return Ok(Imported {
                    source: ServiceSource {
                        network: network.id,
                        import: import.clone(),
                    },
                    ports: service.ports.clone(),
                    holder: service.holder,
                });
            }
            Err(StoreError::missing(
                Resource::PrivateService,
                import.to_string(),
            ))
        })
        .collect()
}

// Gives each declared and imported service its ports and an address: the one the
// spec names, or the first that no other service of the network has. It is
// unique only within the network, since a guest reaches only its own network's
// services.
fn allocate_services(
    spec: &NetworkSpec,
    imported: &[Imported],
    holders: &BTreeMap<DnsLabel, LedgerId>,
) -> Result<Vec<Service>> {
    let mut declared = BTreeMap::<_, Vec<_>>::new();
    for port in &spec.services {
        declared
            .entry(port.service.clone())
            .or_default()
            .push(port.port);
    }

    let taken: BTreeSet<Ipv4Addr> = spec.addresses.values().copied().collect();
    let mut free = private_network::service_addresses().filter(|address| !taken.contains(address));
    let declared = declared.into_iter().map(|(name, ports)| {
        let holder = holders.get(&name).copied();
        (name, ports, holder, None)
    });
    let imported = imported.iter().map(|imported| {
        (
            imported.source.import.service.clone(),
            imported.ports.clone(),
            imported.holder,
            Some(imported.source.clone()),
        )
    });
    declared
        .chain(imported)
        .map(|(name, mut ports, holder, source)| {
            let address = match spec.addresses.get(&name) {
                Some(address) => *address,
                None => free.next().ok_or_else(|| {
                    StoreError::quota_exceeded("private service address space is exhausted")
                })?,
            };
            ports.sort();
            Ok(Service {
                id: ServiceId::new(),
                name,
                ports,
                address,
                holder,
                source,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests;
