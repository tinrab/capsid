use std::{collections::BTreeMap, net::Ipv4Addr};

use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NetworkId, NodeId, ObservedState, ProjectId,
    RequestId, ServiceId, Valid, private_network,
    private_network::{
        Attachment, ConnectRequest, ConnectionStatus, Denial, Inspection, Member, Network,
        NetworkSpec, Service, ServicePort,
    },
    workload::{Lifecycle, State, Workload},
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    controller::{
        ControllerStore, Resource, StoreError, Target,
        receipts::{self, RequestKind},
        records,
    },
    named::{self, Named},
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

const MAX_NETWORKS: u64 = 128;

impl Named for Network {
    type Id = NetworkId;

    const RESOURCE: Resource = Resource::PrivateNetwork;

    const BY_ID: &'static str = "SELECT record FROM private_networks WHERE name IS NOT NULL AND id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str = "SELECT record FROM private_networks WHERE name IS NOT NULL AND name = ?1 AND (?2 IS NULL OR project = ?2)";
}

#[derive(Clone, Copy, Default)]
struct PrivateRole {
    may_call: bool,
    may_serve: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create { spec: NetworkSpec, network: Network },
    Remove { target: String, network: Network },
}

pub(crate) fn validate_attachment(
    connection: &Connection,
    project: ProjectId,
    attachment: Option<&Attachment>,
) -> Result<(), StoreError> {
    if let Some(attachment) = attachment {
        named::find_named::<Network>(connection, Some(project), attachment.network)?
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

impl ControllerStore {
    fn private_role(&self, instance: &Instance) -> Result<PrivateRole, StoreError> {
        let owner: Option<(String, String)> = self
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

        let request: RequestId = request
            .parse()
            .map_err(|_| StoreError::corrupt("private workload launch"))?;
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
                            capsid_model::workload::UpdatePhase::Preparing { .. }
                                | capsid_model::workload::UpdatePhase::Starting { .. }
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

    pub fn inspect_private_network(&self, target: &str) -> Result<Inspection, StoreError> {
        let network = self.find_private_network(target)?;
        let instances = self.list_instances()?;
        let roles = instances
            .iter()
            .map(|instance| Ok((instance.id, self.private_role(instance)?)))
            .collect::<Result<BTreeMap<_, _>, StoreError>>()?;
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

    fn private_source(
        &self,
        request: &ConnectRequest,
        worker: Option<NodeId>,
    ) -> Result<Source, StoreError> {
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
    ) -> Result<Backend, StoreError> {
        let Backends { service, instances } = self.private_destinations(request, worker)?;
        let instance = instances.into_iter().next().ok_or_else(|| {
            StoreError::conflict("private service has no ready backend on a reachable worker")
        })?;
        Ok(Backend { service, instance })
    }

    pub fn private_destinations(
        &self,
        request: &ConnectRequest,
        worker: Option<NodeId>,
    ) -> Result<Backends, StoreError> {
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
    ) -> Result<Instance, StoreError> {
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

    pub fn find_private_network(
        &self,
        target: impl Into<Target<NetworkId>>,
    ) -> Result<Network, StoreError> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn list_private_networks(&self) -> Result<Vec<Network>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM private_networks WHERE name IS NOT NULL AND (?1 IS NULL OR project = ?1)
             ORDER BY name",
            [self.scope],
        )
    }

    pub fn validate_private_attachment(
        &self,
        attachment: Option<&Attachment>,
    ) -> Result<(), StoreError> {
        validate_attachment(&self.connection, self.project(), attachment)
    }

    pub fn create_private_network(
        &mut self,
        request: RequestId,
        spec: Valid<NetworkSpec>,
    ) -> Result<Network, StoreError> {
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

        let project = self.scope.unwrap_or(ProjectId::DEFAULT);
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM private_networks WHERE name = ?1 AND project = ?2)",
            params![spec.name.as_str(), project],
        )? {
            return Err(StoreError::conflict(
                "private network name is already in use",
            ));
        }

        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM private_networks WHERE name IS NOT NULL",
            [],
            MAX_NETWORKS,
            StoreError::busy("private network catalogue is full"),
        )?;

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
            tx.execute(
                "INSERT INTO private_service_addresses (service) VALUES (?1)",
                [id],
            )?;
            let number = tx.last_insert_rowid();
            if !(1..=65534).contains(&number) {
                return Err(StoreError::busy(
                    "private service address space is exhausted",
                ));
            }

            ports.sort();
            services.push(Service {
                id,
                name,
                ports,
                address: Ipv4Addr::new(198, 19, (number >> 8) as u8, number as u8),
            });
        }

        let network = Network {
            project,
            id: NetworkId::new(),
            name: spec.name.clone(),
            services,
        };
        tx.execute(
            "INSERT INTO private_networks (id, name, record, project)
             VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))",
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
        target: &str,
        request: RequestId,
    ) -> Result<Network, StoreError> {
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
                } if old == target => Some(network),
                _ => None,
            },
        )? {
            return Ok(network);
        }

        let network: Network = named::find_named(&tx, self.scope, target)?;
        let attached = records::count(&tx, ATTACHED_INSTANCES, [network.id])?;
        let pending = records::count(&tx, PENDING_RUNS, [network.id])?;
        let declarations = records::count(&tx, WORKLOAD_DECLARATIONS, [network.id])?;
        if attached + pending + declarations != 0 {
            return Err(StoreError::conflict(
                "private network is still referenced by a retained instance, pending run, or workload",
            ));
        }

        tx.execute(
            "UPDATE private_networks SET name = NULL WHERE id = ?1",
            [network.id],
        )?;
        let receipt = Receipt::Remove {
            target: target.into(),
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

fn broader_backend() -> StoreError {
    StoreError::conflict("private service backend has broader egress than its caller")
}

#[cfg(test)]
mod tests;
