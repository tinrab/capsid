use std::{collections::BTreeMap, net::Ipv4Addr};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, Instance, InstanceId, NetworkId, NodeId, ObservedState, ProjectId, RequestId,
    RevisionId, ServiceId, Valid,
    private_network::{
        self, Addressed, Attachment, CallRoute, Canary, ConnectRequest, ConnectionStatus, Denial,
        Endpoint, HttpRule, Identity, Inspection, Member, Network, NetworkSpec, OrdinalView,
        Routes, ServeRoute, Service, ServicePort, ServiceView,
    },
    project::Limit,
    publication::{self, Split},
    workload::{Lifecycle, State, UpdatePhase, UpdateStatus, Workload},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    controller::{ControllerStore, projects::quota},
    conversion::to_u16,
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const WORKLOAD_OWNER: &str = "
    SELECT w.record, i.creation_request FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workloads w ON w.id = l.workload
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

// The lowest number no service holds. A number frees only when the reaper
// deletes its network, a day after removal, so no guest still uses it.
const FREE_ADDRESS: &str = "
    SELECT CASE
        WHEN NOT EXISTS (SELECT 1 FROM private_service_addresses WHERE number = 1) THEN 1
        ELSE (
            SELECT MIN(a.number) + 1 FROM private_service_addresses a
            WHERE NOT EXISTS (
                SELECT 1 FROM private_service_addresses b WHERE b.number = a.number + 1))
    END";

const ALLOCATE_ADDRESS: &str =
    "INSERT INTO private_service_addresses (number, service) VALUES (?1, ?2)";

const ADDRESSES: u32 = 65534;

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

pub struct Backend {
    pub service: ServiceId,
    pub instance: Instance,
    // The port's HTTP rules, and the caller as they name it.
    pub http: Vec<HttpRule>,
    pub caller: Identity,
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

    fn error(self) -> StoreError {
        StoreError::conflict(match self {
            Self::BroaderEgress => "private service backend has broader egress than its caller",
            Self::NotACaller => "private service backends do not list this caller",
        })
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

    // Whether a connection to `addressed` may reach this backend.
    fn addressed(&self, addressed: Addressed) -> bool {
        match addressed {
            Addressed::Service => true,
            Addressed::Ordinal(ordinal) => self.role.ordinal == Some(ordinal),
        }
    }

    fn provides(&self, network: NetworkId, binding: &ServicePort) -> bool {
        self.attachment()
            .is_some_and(|a| a.network == network && a.provide.contains(binding))
    }

    fn allows(&self, network: NetworkId, binding: &ServicePort) -> bool {
        self.attachment()
            .is_some_and(|a| a.network == network && a.allow.contains(binding))
    }

    fn refusal(&self, caller: &Self) -> Option<Refusal> {
        if !caller
            .instance
            .spec
            .egress
            .covers(&self.instance.spec.egress)
        {
            return Some(Refusal::BroaderEgress);
        }

        let admits = self
            .attachment()
            .is_some_and(|a| a.admits(&caller.instance.spec.name, caller.role.workload.as_deref()));
        (!admits).then_some(Refusal::NotACaller)
    }

    fn identity(&self) -> Identity {
        Identity {
            instance: self.instance.spec.name.clone(),
            workload: self.role.workload.clone(),
        }
    }

    // The HTTP rules of the provided `binding`.
    fn rules(&self, binding: &ServicePort) -> Vec<HttpRule> {
        self.attachment()
            .map(|attachment| attachment.rules(binding))
            .unwrap_or_default()
    }

    fn endpoint(&self) -> Option<Endpoint> {
        Some(Endpoint {
            instance: self.instance.id,
            attempt: self.instance.attempt,
            node: self.instance.worker?,
        })
    }
}

// The backends that admit `caller`, and why the first of the others refused it.
fn admitted<'a>(
    caller: &Party,
    backends: impl Iterator<Item = &'a Party>,
) -> (Vec<&'a Party>, Option<Refusal>) {
    let mut refusal = None;
    let mut admitted = Vec::new();
    for backend in backends {
        match backend.refusal(caller) {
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

    // Every attached instance that is not removed, in a stable order.
    fn parties(&self) -> Result<Vec<Party>> {
        let mut instances = self.list_instances()?;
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

    pub fn inspect_private_network(
        &self,
        target: impl Into<Target<NetworkId>>,
    ) -> Result<Inspection> {
        let target = target.into();
        let network = self.find_private_network(&target)?;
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
                        let (backends, refusal) = admitted(
                            member,
                            parties.iter().filter(|backend| {
                                backend.instance.worker.is_some()
                                    == member.instance.worker.is_some()
                                    && backend.serving()
                                    && backend.provides(network.id, destination)
                            }),
                        );
                        let ready_backends: Vec<_> =
                            backends.iter().map(|backend| backend.instance.id).collect();
                        let denial = if !active {
                            Some(Denial::CallerInactive)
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

    // A ready backend for a caller on this host, chosen at random so that
    // connections spread over the replicas, weighted by a canary split. Only
    // a daemon with no workers decides here; a cluster's workers decide from
    // their routes.
    pub fn private_destination(&self, request: &ConnectRequest) -> Result<Backend> {
        let caller = self.party(self.find_instance(request.instance)?)?;
        if caller.instance.attempt != request.attempt
            || caller.instance.worker.is_some()
            || !caller.calling()
        {
            return Err(StoreError::conflict(
                "private caller attempt is not active on this host",
            ));
        }

        let attachment = caller
            .attachment()
            .ok_or_else(|| StoreError::conflict("caller has no private network attachment"))?;
        let network = self.find_private_network(attachment.network)?;
        let (service, addressed) = network
            .services
            .iter()
            .filter(|s| s.ports.contains(&request.port))
            .find_map(|s| Some((s, s.addressed(request.address)?)))
            .ok_or_else(|| {
                StoreError::conflict("private destination is not a declared service port")
            })?;
        let binding = ServicePort {
            service: service.name.clone(),
            port: request.port,
        };
        if !caller.allows(network.id, &binding) {
            return Err(StoreError::conflict(
                "private service access denied for this caller",
            ));
        }

        let parties = self.parties()?;
        let (backends, refusal) = admitted(
            &caller,
            parties.iter().filter(|backend| {
                backend.instance.worker.is_none()
                    && backend.serving()
                    && backend.provides(network.id, &binding)
                    && backend.addressed(addressed)
            }),
        );
        let canary = canary(&backends);
        let backends = publication::ordered(
            backends,
            // Only a random rotation; dropping the high bits is intended.
            Uuid::new_v4().as_u128() as usize,
            canary.as_ref().map(|canary| canary.percent),
            |backend| {
                canary
                    .as_ref()
                    .is_some_and(|canary| canary.backends.contains(&backend.instance.id))
            },
        );
        match (backends.first(), refusal) {
            (Some(backend), _) => Ok(Backend {
                service: service.id,
                instance: backend.instance.clone(),
                http: backend.rules(&binding),
                caller: caller.identity(),
            }),
            (None, Some(reason)) => Err(reason.error()),
            (None, None) => Err(StoreError::conflict(
                "private service has no ready backend on this host",
            )),
        }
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

        let parties = self.parties()?;
        let ready: Vec<&Party> = parties
            .iter()
            .filter(|backend| {
                backend.serving()
                    && backend.refusal(&caller).is_none()
                    && bindings
                        .iter()
                        .any(|binding| backend.provides(network.id, binding))
            })
            .collect();
        let ordinals: Vec<OrdinalView> = service
            .addresses()
            .filter_map(|(address, addressed)| match addressed {
                Addressed::Ordinal(ordinal) => Some(OrdinalView {
                    ordinal,
                    address,
                    ready: ready.iter().any(|backend| backend.addressed(addressed)),
                }),
                Addressed::Service => None,
            })
            .collect();
        let mut instances: Vec<String> = ready
            .iter()
            .map(|backend| backend.instance.id.to_string())
            .collect();
        instances.sort_unstable();
        let version = ContentDigest::of(instances.join(",").as_bytes()).to_string();
        Ok(ServiceView {
            name: service.name.clone(),
            address: service.address,
            ports: bindings.iter().map(|binding| binding.port).collect(),
            ready: to_u16(ready.len(), "ready service instances")?,
            ordinals,
            version,
        })
    }

    // A worker's routes: for each caller on it, the backends behind each
    // address of each service it allows (an ordinal name's address reaches
    // only the replica with that ordinal), and for each backend on it, the
    // callers of each service it provides. The checks are those of
    // `private_destination`, so a worker decides as the controller would have
    // when it compiled them.
    pub fn private_routes(&self, node: NodeId) -> Result<Routes> {
        let parties = self.parties()?;
        let networks: BTreeMap<NetworkId, Network> = self
            .list_private_networks()?
            .into_iter()
            .map(|network| (network.id, network))
            .collect();
        let local = |party: &&Party| party.instance.worker == Some(node);
        let mut routes = Routes::default();
        for caller in parties.iter().filter(local).filter(|p| p.calling()) {
            let (Some(attachment), Some(endpoint)) = (caller.attachment(), caller.endpoint())
            else {
                continue;
            };
            let Some(network) = networks.get(&attachment.network) else {
                continue;
            };
            for binding in &attachment.allow {
                let Ok(service) = network.service(binding) else {
                    continue;
                };
                for (address, addressed) in service.addresses() {
                    let backends: Vec<&Party> = parties
                        .iter()
                        .filter(|backend| {
                            backend.serving()
                                && backend.provides(network.id, binding)
                                && backend.addressed(addressed)
                                && backend.refusal(caller).is_none()
                        })
                        .collect();
                    routes.calls.push(CallRoute {
                        caller: endpoint,
                        address,
                        port: binding.port,
                        service: service.id,
                        backends: backends
                            .iter()
                            .filter_map(|backend| backend.endpoint())
                            .collect(),
                        canary: canary(&backends),
                    });
                }
            }
        }

        for backend in parties.iter().filter(local).filter(|p| p.serving()) {
            let (Some(attachment), Some(endpoint)) = (backend.attachment(), backend.endpoint())
            else {
                continue;
            };
            let Some(network) = networks.get(&attachment.network) else {
                continue;
            };
            for binding in &attachment.provide {
                let Ok(service) = network.service(binding) else {
                    continue;
                };
                let callers: Vec<&Party> = parties
                    .iter()
                    .filter(|caller| {
                        caller.calling()
                            && caller.allows(network.id, binding)
                            && backend.refusal(caller).is_none()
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
                    callers: callers
                        .iter()
                        .filter_map(|caller| caller.endpoint())
                        .collect(),
                    http,
                    identities,
                });
            }
        }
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
            services: allocate_services(&tx, &spec)?,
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

// The lowest free address in 198.19.0.0/16, which `service` holds until the
// reaper purges its removed network.
fn allocate_address(connection: &Connection, service: ServiceId) -> Result<Ipv4Addr> {
    let number: u32 = records::value(connection, FREE_ADDRESS, [])?.unwrap_or(1);
    if !(1..=ADDRESSES).contains(&number) {
        return Err(StoreError::quota_exceeded(
            "private service address space is exhausted",
        ));
    }

    records::execute(connection, ALLOCATE_ADDRESS, params![number, service])?;
    // ADDRESSES keeps the number within the low two bytes.
    let [_, _, high, low] = number.to_be_bytes();
    Ok(Ipv4Addr::new(198, 19, high, low))
}

// Gives each declared service its ports, an address, and one for each of its
// ordinal names.
fn allocate_services(connection: &Connection, spec: &NetworkSpec) -> Result<Vec<Service>> {
    let mut ports = BTreeMap::<_, Vec<_>>::new();
    for port in &spec.services {
        ports
            .entry(port.service.clone())
            .or_default()
            .push(port.port);
    }

    let mut services = Vec::new();
    for (name, mut ports) in ports {
        let id = ServiceId::new();
        let address = allocate_address(connection, id)?;
        let count = spec.ordinals.get(&name).copied().unwrap_or(0);
        let ordinals = (0..count)
            .map(|_| allocate_address(connection, id))
            .collect::<Result<_>>()?;
        ports.sort();
        services.push(Service {
            id,
            name,
            ports,
            address,
            ordinals,
        });
    }
    Ok(services)
}

#[cfg(test)]
mod tests;
