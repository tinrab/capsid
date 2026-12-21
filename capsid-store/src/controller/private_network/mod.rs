use std::{
    collections::{BTreeMap, BTreeSet},
    iter,
    net::Ipv4Addr,
    num::NonZeroU16,
};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, EgressPolicy, Instance, InstanceId, LedgerId, NetworkId, NodeId, ObservedState,
    ProjectId, RequestId, RevisionId, ServiceId, Valid,
    ledger::{Ledger, Writer},
    load::Wakes,
    private_network::{
        self, Addressed, Attachment, CallRoute, Canary, ConnectionStatus, Denial, DnsLabel,
        Endpoint, HolderView, Identity, Inspection, Member, Network, NetworkSpec, OrdinalView,
        Routes, ServeRoute, Service, ServiceHolder, ServicePort, ServiceSource, ServiceView,
    },
    project::Limit,
    publication::Split,
    workload::{Lifecycle, State, UpdatePhase, UpdateStatus, Workload},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, durables, faults, ledgers,
        projects::{path_ids, quota},
    },
    conversion::to_u16,
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const WORKLOAD_OWNER: &str = "
    SELECT w.record, i.creation_request FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workload_records w ON w.id = l.workload
    WHERE i.id = ?1";

const ATTACHED_INSTANCES: &str = "
    SELECT COUNT(*) FROM instances
    WHERE json_extract(record, '$.spec.private_network.network') = ?1
        AND state <> 'removed'";

const PENDING_RUNS: &str = "
    SELECT COUNT(*) FROM run_intents
    WHERE json_extract(record, '$.run.private_network.network') = ?1
        AND json_extract(record, '$.state.kind') = 'pending'";

const WORKLOAD_DECLARATIONS: &str = "
    SELECT COUNT(*) FROM workload_revisions r
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
        AND json_extract(r.record, '$.spec.private_network.network') = ?1";

const NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM private_networks WHERE name = ?1 AND project = ?2)";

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
    INSERT INTO private_networks (id, name, record, project)
    VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))";

const RELEASE_NAME: &str = "UPDATE private_networks SET name = NULL WHERE id = ?1";

const UPDATE_PRIVATE_NETWORK: &str = "UPDATE private_networks SET record = ?2 WHERE id = ?1";

// The live networks that import a service of the network ?1, by path.
const IMPORTERS: &str = "
    SELECT p.path || '/' || n.name FROM private_networks n
    JOIN projects p ON p.id = n.project
    WHERE n.name IS NOT NULL AND EXISTS (
        SELECT 1 FROM json_each(n.record, '$.services') s
        WHERE json_extract(s.value, '$.source.network') = ?1)
    ORDER BY p.path, n.name";

impl Named for Network {
    type Id = NetworkId;

    const RESOURCE: Resource = Resource::PrivateNetwork;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM private_networks
        WHERE name IS NOT NULL AND id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM private_networks
        WHERE name IS NOT NULL AND name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
}

#[derive(Clone, Default)]
struct PrivateRole {
    may_call: bool,
    may_serve: bool,
    // The workload the instance is a replica of, for callers rules.
    workload: Option<String>,
    // The serving replica's ordinal, which its ordinal names reach.
    ordinal: Option<u16>,
    // The serving replica's revision, and the split its workload's update
    // routes connections by.
    revision: Option<RevisionId>,
    split: Option<Split>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create { spec: NetworkSpec, network: Network },
    Remove { target: String, network: Network },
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
    // application observation reaches the controller, as a job may; stopped,
    // unknown, and superseded attempts may not.
    fn calling(&self) -> bool {
        let pending = self.instance.desired == DesiredState::Running
            && matches!(self.instance.observed, ObservedState::Pending { .. });
        self.role.may_call && (private_network::active(&self.instance) || pending)
    }

    fn serving(&self) -> bool {
        self.instance.serves_traffic() && self.role.may_serve
    }

    // A sandbox that is no replica and wakes for a call. A replica wakes by its
    // workload.
    fn wakeable(&self) -> Option<Wakeable> {
        let attachment = self.attachment()?;
        let wakes = self.role.workload.is_none()
            && self.role.may_serve
            && !attachment.provide.is_empty()
            && self.instance.holds_calls();
        wakes.then(|| Wakeable {
            wakes: Wakes::Instance(self.instance.id),
            sleeping: Vec::new(),
            egress: self.instance.spec.egress,
            attachment: attachment.clone(),
        })
    }

    // Whether a connection to `addressed` may reach this backend, given the
    // writer holding each ledger's claim.
    fn addressed(&self, addressed: Addressed, holders: &Holders) -> bool {
        match addressed {
            Addressed::Service => true,
            Addressed::Ordinal(ordinal) => self.role.ordinal == Some(ordinal),
            Addressed::Holder(ledger) => {
                holders.get(&ledger)
                    == Some(&Writer::Attempt {
                        instance: self.instance.id,
                        attempt: self.instance.attempt,
                    })
            }
        }
    }

    fn provides(&self, network: NetworkId, binding: &ServicePort) -> bool {
        self.attachment()
            .is_some_and(|a| a.network == network && a.provide.contains(binding))
    }

    fn identity(&self) -> Identity {
        Identity {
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

    let admits = attachment
        .is_some_and(|a| a.admits(&caller.instance.spec.name, caller.role.workload.as_deref()));
    (!admits).then_some(Refusal::NotACaller)
}

// A workload that gets a replica when a call finds none, or a sandbox that
// wakes. A workload may have no replica to ask who may call it, so its template
// answers.
struct Wakeable {
    wakes: Wakes,

    // The ordinals that a call wakes by name: one that sleeps comes back, and a
    // service scaled to zero has none to name.
    sleeping: Vec<u16>,

    egress: EgressPolicy,
    attachment: Attachment,
}

impl Wakeable {
    // A holder name wakes nothing: the holder is a replica that runs.
    fn addressed(&self, addressed: Addressed) -> bool {
        match addressed {
            Addressed::Service => true,
            Addressed::Ordinal(ordinal) => self.sleeping.contains(&ordinal),
            Addressed::Holder(_) => false,
        }
    }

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
            return Ok(PrivateRole {
                may_call: instance.publisher.is_none(),
                may_serve: instance.publisher.is_none(),
                ..PrivateRole::default()
            });
        };
        let workload: Workload = records::decode(&record)?;
        if workload.state != Lifecycle::Active {
            return Ok(PrivateRole::default());
        }

        let split = workload
            .update_status
            .as_ref()
            .and_then(UpdateStatus::split);
        for replica in &workload.replicas {
            if matches!(replica.state, State::Bound { instance: id } if id == instance.id) {
                return Ok(PrivateRole {
                    may_call: true,
                    may_serve: true,
                    workload: Some(workload.name),
                    ordinal: Some(replica.ordinal),
                    revision: Some(replica.revision),
                    split,
                });
            }

            // A candidate may need a database to start or become ready. Only
            // the promoted bound instance may receive private connections.
            let initial = replica.run_request == request && replica.state == State::Pending;
            let candidate = matches!(replica.state, State::Bound { .. })
                && replica.rollout.as_ref().is_some_and(|rollout| {
                    rollout.selection.run_request == request
                        && matches!(
                            rollout.phase,
                            UpdatePhase::Preparing { .. } | UpdatePhase::Starting { .. }
                        )
                });
            if initial || candidate {
                return Ok(PrivateRole {
                    may_call: true,
                    may_serve: false,
                    workload: Some(workload.name),
                    ..PrivateRole::default()
                });
            }
        }
        Ok(PrivateRole::default())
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
        let mut instances = self.all_instances()?;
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

    fn networks(&self) -> Result<BTreeMap<NetworkId, Network>> {
        Ok(self
            .all_private_networks()?
            .into_iter()
            .map(|network| (network.id, network))
            .collect())
    }

    pub fn inspect_private_network(
        &self,
        target: impl Into<Target<NetworkId>>,
    ) -> Result<Inspection> {
        let target = target.into();
        let network = self.find_private_network(&target)?;
        let networks = self.networks()?;
        let parties = self.parties()?;
        let members = parties
            .iter()
            .filter_map(|member| {
                let attachment = member.attachment().filter(|a| a.network == network.id)?;
                let active = private_network::active(&member.instance) && member.role.may_call;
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
    pub fn private_service_view(&self, caller: InstanceId, name: &str) -> Result<ServiceView> {
        let missing = || StoreError::missing(Resource::PrivateService, name.to_owned());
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
        let ready: Vec<&Party> = parties
            .iter()
            .filter(|backend| {
                backend.serving()
                    && bindings.iter().any(|binding| {
                        Serving::of(&networks, &network, binding).is_some_and(|serving| {
                            backend.provides(serving.network, binding)
                                && serving.admits(backend, &caller)
                        })
                    })
            })
            .collect();
        let ordinals: Vec<OrdinalView> = service
            .addresses()
            .filter_map(|(address, addressed)| match addressed {
                Addressed::Ordinal(ordinal) => Some(OrdinalView {
                    ordinal,
                    address,
                    ready: ready
                        .iter()
                        .any(|backend| backend.addressed(addressed, &holders)),
                }),
                Addressed::Service | Addressed::Holder(_) => None,
            })
            .collect();
        let holding = service.holder.and_then(|holder| {
            ready
                .iter()
                .find(|backend| backend.addressed(Addressed::Holder(holder.ledger), &holders))
        });
        let holder = service.holder.map(|holder| HolderView {
            address: holder.address,
            ready: holding.is_some(),
            ordinal: holding.and_then(|backend| backend.role.ordinal),
        });
        let wakes = ready.is_empty()
            && self.wakeable(&parties)?.iter().any(|service| {
                bindings.iter().any(|binding| {
                    Serving::of(&networks, &network, binding)
                        .is_some_and(|serving| service.admits(&caller, serving, binding))
                })
            });
        let mut instances: Vec<String> = ready
            .iter()
            .map(|backend| backend.instance.id.to_string())
            .collect();
        instances.sort_unstable();
        if let Some(holding) = holding {
            instances.push(format!("holder={}", holding.instance.id));
        }

        let version = ContentDigest::of(instances.join(",").as_bytes()).to_string();
        Ok(ServiceView {
            name: service.name.clone(),
            address: service.address,
            ports: bindings.iter().map(|binding| binding.port).collect(),
            ready: to_u16(ready.len(), "ready service instances")?,
            wakes,
            ordinals,
            holder,
            version,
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
            if let Some(attachment) = launch.private_network
                && admission.hold
                && !admission.full
            {
                wakeable.push(Wakeable {
                    wakes: Wakes::Workload(workload.id),
                    sleeping: self.sleeping_ordinals(&workload)?,
                    egress: launch.egress,
                    attachment,
                });
            }
        }
        Ok(wakeable)
    }

    // A worker's routes: for each caller on it, the backends behind each
    // address of each service it allows (an ordinal name's address reaches
    // only the replica with that ordinal), for each backend on it, the
    // callers of each service it provides, and the durable shards it owns or
    // keeps.
    pub fn private_routes(&self, node: NodeId) -> Result<Routes> {
        let parties = self.parties()?;
        let networks = self.networks()?;
        let wakeable = self.wakeable(&parties)?;
        let holders = ledgers::holders(&self.connection)?;
        let local = |party: &&Party| party.instance.worker == node;
        let mut routes = Routes::default();
        for caller in parties.iter().filter(local).filter(|p| p.calling()) {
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
                // An unshared import keeps its addresses, which reach nothing.
                let serving = Serving::of(&networks, network, binding);
                for (address, addressed) in service.addresses() {
                    let backends: Vec<&Party> = serving.map_or_else(Vec::new, |serving| {
                        parties
                            .iter()
                            .filter(|backend| {
                                backend.serving()
                                    && backend.provides(serving.network, binding)
                                    && backend.addressed(addressed, &holders)
                                    && serving.admits(backend, caller)
                            })
                            .collect()
                    });
                    routes.calls.push(CallRoute {
                        caller: endpoint,
                        address,
                        port: binding.port,
                        service: serving.map_or(service.id, |serving| serving.service),
                        backends: backends.iter().map(|backend| backend.endpoint()).collect(),
                        canary: canary(&backends),
                        wakes: serving
                            .and_then(|serving| {
                                wakeable.iter().find(|service| {
                                    service.addressed(addressed)
                                        && service.admits(caller, serving, binding)
                                })
                            })
                            .map(|service| service.wakes),
                    });
                }
            }
        }

        for backend in parties.iter().filter(local).filter(|p| p.serving()) {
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
                        .map(|caller| (caller.instance.id, caller.identity()))
                        .collect()
                };
                routes.serves.push(ServeRoute {
                    backend: endpoint,
                    service: service.id,
                    port: binding.port,
                    callers: callers.iter().map(|caller| caller.endpoint()).collect(),
                    http,
                    identities,
                });
            }
        }

        (routes.durables, routes.removed_durables, routes.seats) =
            durables::durable_routes(&self.connection, node)?;
        routes.sleepers = self.sleeping_publishers(node)?;
        (routes.ledgers, routes.held_ledgers) = ledgers::ledger_routes(&self.connection, node)?;
        let here: BTreeSet<InstanceId> = parties
            .iter()
            .filter(local)
            .map(|party| party.instance.id)
            .collect();
        routes.faults = faults::call_faults(&self.connection, &here)?;
        routes.blob_copies = self.blob_copies(node)?;
        Ok(routes)
    }

    pub fn find_private_network(&self, target: impl Into<Target<NetworkId>>) -> Result<Network> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn list_private_networks(&self) -> Result<Vec<Network>> {
        records::list(&self.connection, LIST_PRIVATE_NETWORKS, [self.scope.glob()])
    }

    // Every project's networks, for the worker's catalogue.
    pub fn all_private_networks(&self) -> Result<Vec<Network>> {
        records::list(
            &self.connection,
            LIST_PRIVATE_NETWORKS,
            [Option::<ProjectId>::None],
        )
    }

    pub fn validate_private_attachment(&self, attachment: Option<&Attachment>) -> Result<()> {
        validate_attachment(&self.connection, self.project(), attachment)
    }

    pub fn create_private_network(
        &mut self,
        request: RequestId,
        spec: Valid<NetworkSpec>,
    ) -> Result<Network> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        if let Some(network) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::PrivateNetwork,
            request,
            |old: Receipt| match old {
                Receipt::Create { spec: old, network } if old == spec => Some(network),
                _ => None,
            },
        )? {
            return Ok(network);
        }

        if records::exists(&tx, NAME_TAKEN, params![spec.name.as_str(), project])? {
            return Err(StoreError::conflict(
                "private network name is already in use",
            ));
        }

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
            params![network.id, spec.name.as_str(), records::encode(&network)?],
        )?;
        let receipt = Receipt::Create {
            spec,
            network: network.clone(),
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::PrivateNetwork,
            request,
            &receipt,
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

        records::execute(
            &tx,
            UPDATE_PRIVATE_NETWORK,
            params![network.id, records::encode(&network)?],
        )?;
        tx.commit()?;
        Ok(network)
    }

    pub fn remove_private_network(
        &mut self,
        target: impl Into<Target<NetworkId>>,
        request: RequestId,
    ) -> Result<Network> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(network) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::PrivateNetwork,
            request,
            |old: Receipt| match old {
                Receipt::Remove {
                    target: old,
                    network,
                } if target.to_string() == old => Some(network),
                _ => None,
            },
        )? {
            return Ok(network);
        }

        let network: Network = named::find_named(&tx, self.scope, &target)?;
        let importers: Vec<String> = records::values(&tx, IMPORTERS, [network.id])?;
        if !importers.is_empty() {
            return Err(StoreError::conflict(format!(
                "networks below import its services: {}",
                importers.join(", ")
            )));
        }

        let attached = records::count(&tx, ATTACHED_INSTANCES, [network.id])?;
        let pending = records::count(&tx, PENDING_RUNS, [network.id])?;
        let declarations = records::count(&tx, WORKLOAD_DECLARATIONS, [network.id])?;
        if attached + pending + declarations != 0 {
            return Err(StoreError::conflict(
                "private network is still referenced by a retained instance, pending run, or workload",
            ));
        }

        records::execute(&tx, RELEASE_NAME, [network.id])?;
        let receipt = Receipt::Remove {
            target: target.to_string(),
            network: network.clone(),
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::PrivateNetwork,
            request,
            &receipt,
        )?;
        tx.commit()?;
        Ok(network)
    }
}

// A service a network imports, as its source network declares it.
struct Imported {
    source: ServiceSource,

    ports: Vec<NonZeroU16>,

    ordinals: usize,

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
                    ordinals: service.ordinals.len(),
                    holder: service.holder.map(|holder| holder.ledger),
                });
            }
            Err(StoreError::missing(
                Resource::PrivateService,
                import.to_string(),
            ))
        })
        .collect()
}

// Gives each declared and imported service its ports, an address, and one
// for each of its ordinal names and its holder name: the addresses the spec
// names, then the lowest numbers no other service of the network holds. The
// numbers are unique only within the network, since a guest reaches only its
// own network's services.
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

    let mut taken: BTreeSet<Ipv4Addr> = spec
        .addresses
        .values()
        .flat_map(|addresses| {
            iter::once(addresses.address)
                .chain(addresses.ordinals.clone())
                .chain(addresses.holder)
        })
        .collect();
    let mut next = 1;
    let mut allocate = || loop {
        let address = private_network::service_address(next).ok_or_else(|| {
            StoreError::quota_exceeded("private service address space is exhausted")
        })?;
        next += 1;
        if taken.insert(address) {
            return Ok::<_, StoreError>(address);
        }
    };

    let declared = declared.into_iter().map(|(name, ports)| {
        let count = usize::from(spec.ordinals.get(&name).copied().unwrap_or(0));
        let holder = holders.get(&name).copied();
        (name, ports, count, holder, None)
    });
    let imported = imported.iter().map(|imported| {
        (
            imported.source.import.service.clone(),
            imported.ports.clone(),
            imported.ordinals,
            imported.holder,
            Some(imported.source.clone()),
        )
    });
    let mut services = Vec::new();
    for (name, mut ports, count, ledger, source) in declared.chain(imported) {
        let named = spec.addresses.get(&name);
        let (address, ordinals) = match named {
            Some(addresses) if addresses.ordinals.len() != count => {
                return Err(StoreError::conflict(format!(
                    "service {name} has {count} ordinal names, not {}",
                    addresses.ordinals.len()
                )));
            }
            Some(addresses) => (addresses.address, addresses.ordinals.clone()),
            None => {
                let address = allocate()?;
                let ordinals = (0..count).map(|_| allocate()).collect::<Result<_>>()?;
                (address, ordinals)
            }
        };
        let holder = match (ledger, named.and_then(|addresses| addresses.holder)) {
            (Some(ledger), Some(address)) => Some(ServiceHolder { address, ledger }),
            (Some(ledger), None) => Some(ServiceHolder {
                address: allocate()?,
                ledger,
            }),
            (None, _) => None,
        };
        ports.sort();
        services.push(Service {
            id: ServiceId::new(),
            name,
            ports,
            address,
            ordinals,
            holder,
            source,
        });
    }
    Ok(services)
}

#[cfg(test)]
mod tests;
