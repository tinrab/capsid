use std::{collections::BTreeMap, net::Ipv4Addr};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NetworkId, NodeId, ObservedState, ProjectId,
    RequestId, ServiceId, Valid,
    private_network::{
        self, Attachment, ConnectRequest, ConnectionStatus, Denial, Inspection, Member, Network,
        NetworkSpec, Service, ServicePort,
    },
    project::Limit,
    workload::{Lifecycle, State, UpdatePhase, Workload},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    controller::{ControllerStore, projects::quota},
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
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

const LIST: &str = "
    SELECT record FROM private_networks
    WHERE name IS NOT NULL
        AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
    ORDER BY name";

const INSERT: &str = "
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

    const BY_ID: &'static str = "
        SELECT record FROM private_networks
        WHERE name IS NOT NULL AND id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM private_networks
        WHERE name IS NOT NULL AND name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

#[derive(Clone, Copy, Default)]
struct PrivateRole {
    may_call: bool,
    may_serve: bool,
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

struct Source {
    network: NetworkId,
    service: ServiceId,
    binding: ServicePort,
}

pub struct Backend {
    pub service: ServiceId,
    pub instance: Instance,
}

pub struct Backends {
    pub service: ServiceId,
    pub instances: Vec<Instance>,
}

impl Backends {
    // The backends in random order, so that connections spread over the
    // replicas instead of all going to the first.
    pub fn shuffled(mut self) -> Self {
        shuffle(&mut self.instances);
        self
    }
}

// A Fisher-Yates shuffle drawing from the random bits of a version 4 UUID.
fn shuffle<T>(items: &mut [T]) {
    for index in (1..items.len()).rev() {
        let other = (Uuid::new_v4().as_u128() % (index as u128 + 1)) as usize;
        items.swap(index, other);
    }
}

impl ControllerStore {
    fn private_role(&self, instance: &Instance) -> Result<PrivateRole> {
        let owner: Option<(String, RequestId)> = self
            .connection
            .query_row(WORKLOAD_OWNER, [instance.id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        let Some((record, request)) = owner else {
            return Ok(PrivateRole {
                may_call: instance.publisher.is_none(),
                may_serve: instance.publisher.is_none(),
            });
        };
        let workload: Workload = records::decode(&record)?;
        if workload.state != Lifecycle::Active {
            return Ok(PrivateRole::default());
        }

        for replica in &workload.replicas {
            if matches!(replica.state, State::Bound { instance: id } if id == instance.id) {
                return Ok(PrivateRole {
                    may_call: true,
                    may_serve: true,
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
                });
            }
        }
        Ok(PrivateRole::default())
    }

    pub fn inspect_private_network(
        &self,
        target: impl Into<Target<NetworkId>>,
    ) -> Result<Inspection> {
        let target = target.into();
        let network = self.find_private_network(&target)?;
        let instances = self.list_instances()?;
        let roles = instances
            .iter()
            .map(|instance| Ok((instance.id, self.private_role(instance)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let members = instances
            .iter()
            .filter_map(|instance| {
                let attachment = instance.spec.private_network.as_ref()?;
                if attachment.network != network.id || instance.observed == ObservedState::Removed {
                    return None;
                }
                Some(Member {
                    instance: instance.id,
                    name: instance.spec.name.to_string(),
                    attempt: instance.attempt,
                    worker: instance.worker,
                    active: private_network::active(instance) && roles[&instance.id].may_call,
                    ready: instance.serves_traffic() && roles[&instance.id].may_serve,
                    attachment: attachment.clone(),
                    denial: if !private_network::active(instance) || !roles[&instance.id].may_call {
                        Some(Denial::CallerInactive)
                    } else if attachment.allow.is_empty() {
                        Some(Denial::NoServicePermission)
                    } else {
                        None
                    },
                    connections: attachment
                        .allow
                        .iter()
                        .map(|destination| {
                            let ready_backends: Vec<_> = instances
                                .iter()
                                .filter(|backend| {
                                    backend.worker.is_some() == instance.worker.is_some()
                                        && backend.serves_traffic()
                                        && roles[&backend.id].may_serve
                                        && backend.spec.private_network.as_ref().is_some_and(|a| {
                                            a.network == network.id
                                                && a.provide.contains(destination)
                                        })
                                })
                                .map(|backend| backend.id)
                                .collect();
                            let denial = if !private_network::active(instance)
                                || !roles[&instance.id].may_call
                            {
                                Some(Denial::CallerInactive)
                            } else if ready_backends.is_empty() {
                                Some(Denial::NoReadyBackend)
                            } else {
                                None
                            };
                            ConnectionStatus {
                                destination: destination.clone(),
                                ready_backends,
                                denial,
                            }
                        })
                        .collect(),
                })
            })
            .collect();
        Ok(Inspection { network, members })
    }

    fn private_source(&self, request: &ConnectRequest, worker: Option<NodeId>) -> Result<Source> {
        let source = self.find_instance(request.instance)?;
        // The owning worker checks its live local attempt before
        // asking. A job can connect before its first application observation
        // reaches the controller. Pending intent remains bound to that worker
        // and attempt; stopped, unknown, and superseded attempts still fail.
        let pending_observation = source.desired == DesiredState::Running
            && matches!(source.observed, ObservedState::Pending { .. });
        if source.attempt != request.attempt
            || source.worker != worker
            || !(private_network::active(&source) || pending_observation)
            || !self.private_role(&source)?.may_call
        {
            return Err(StoreError::conflict(
                "private caller attempt is not active on this worker",
            ));
        }

        let attachment = source
            .spec
            .private_network
            .as_ref()
            .ok_or_else(|| StoreError::conflict("caller has no private network attachment"))?;
        let network = self.find_private_network(attachment.network)?;
        let service = network
            .services
            .iter()
            .find(|s| s.address == request.address && s.ports.contains(&request.port))
            .ok_or_else(|| {
                StoreError::conflict("private destination is not a declared service port")
            })?;
        let binding = ServicePort {
            service: service.name.clone(),
            port: request.port,
        };
        if !attachment.allow.contains(&binding) {
            return Err(StoreError::conflict(
                "private service access denied for this caller",
            ));
        }
        Ok(Source {
            network: network.id,
            service: service.id,
            binding,
        })
    }

    pub fn private_destination(
        &self,
        request: &ConnectRequest,
        worker: Option<NodeId>,
    ) -> Result<Backend> {
        let Backends { service, instances } =
            self.private_destinations(request, worker)?.shuffled();
        let instance = instances.into_iter().next().ok_or_else(|| {
            StoreError::conflict("private service has no ready backend on a reachable worker")
        })?;
        Ok(Backend { service, instance })
    }

    pub fn private_destinations(
        &self,
        request: &ConnectRequest,
        worker: Option<NodeId>,
    ) -> Result<Backends> {
        let Source {
            network,
            service,
            binding,
        } = self.private_source(request, worker)?;
        let caller = self.find_instance(request.instance)?.spec.egress;
        let mut instances = self.list_instances()?;
        instances.sort_by_key(|i| i.id);
        let mut targets = Vec::new();
        let mut broader = false;
        for instance in instances {
            if instance.worker.is_some() == worker.is_some()
                && instance.serves_traffic()
                && self.private_role(&instance)?.may_serve
                && instance
                    .spec
                    .private_network
                    .as_ref()
                    .is_some_and(|a| a.network == network && a.provide.contains(&binding))
            {
                if caller.covers(&instance.spec.egress) {
                    targets.push(instance);
                } else {
                    broader = true;
                }
            }
        }

        if targets.is_empty() && broader {
            return Err(broader_backend());
        }
        Ok(Backends {
            service,
            instances: targets,
        })
    }

    pub fn check_private_destination(
        &self,
        request: &ConnectRequest,
        worker: NodeId,
        service: ServiceId,
        target: InstanceId,
        attempt: AttemptId,
    ) -> Result<Instance> {
        let Source {
            network,
            service: current,
            binding,
        } = self.private_source(request, Some(worker))?;
        let instance = self.find_instance(target)?;
        if !self
            .find_instance(request.instance)?
            .spec
            .egress
            .covers(&instance.spec.egress)
        {
            return Err(broader_backend());
        }

        if current != service
            || instance.attempt != attempt
            || !instance.serves_traffic()
            || !self.private_role(&instance)?.may_serve
            || !instance
                .spec
                .private_network
                .as_ref()
                .is_some_and(|a| a.network == network && a.provide.contains(&binding))
        {
            return Err(StoreError::conflict(
                "private route no longer authorizes this ready backend",
            ));
        }
        Ok(instance)
    }

    pub fn find_private_network(&self, target: impl Into<Target<NetworkId>>) -> Result<Network> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn list_private_networks(&self) -> Result<Vec<Network>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    // Every project's networks, for the worker's catalogue.
    pub fn all_private_networks(&self) -> Result<Vec<Network>> {
        records::list(&self.connection, LIST, [Option::<ProjectId>::None])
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
        tx.prepare_cached(INSERT)?.execute(params![
            network.id,
            spec.name.as_str(),
            records::encode(&network)?
        ])?;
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

        tx.prepare_cached(RELEASE_NAME)?.execute([network.id])?;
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

// Gives each declared service its ports and an address in 198.19.0.0/16
// numbered by the service's row in `private_service_addresses`.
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
        let number: u32 = records::value(connection, FREE_ADDRESS, [])?.unwrap_or(1);
        if !(1..=ADDRESSES).contains(&number) {
            return Err(StoreError::quota_exceeded(
                "private service address space is exhausted",
            ));
        }

        connection
            .prepare_cached(ALLOCATE_ADDRESS)?
            .execute(params![number, id])?;

        ports.sort();
        services.push(Service {
            id,
            name,
            ports,
            address: Ipv4Addr::new(198, 19, (number >> 8) as u8, number as u8),
        });
    }
    Ok(services)
}

fn broader_backend() -> StoreError {
    StoreError::conflict("private service backend has broader egress than its caller")
}

#[cfg(test)]
mod tests;
