//! Replay-safe private network catalogue. Tombstones reserve service addresses.
use super::{ControllerStore, StoreError};
use crate::{
    domain::{
        AttemptId, DesiredState, Instance, InstanceId, NetworkId, NodeId, ObservedState, RequestId,
        ServiceId,
    },
    private_network::{
        Attachment, ConnectRequest, ConnectionStatus, Denial, Inspection, Member, Network,
        NetworkSpec, Service, ServicePort,
    },
    workload::{Lifecycle, State, Workload},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{collections::BTreeMap, net::Ipv4Addr};

#[derive(Clone, Copy, Default)]
struct PrivateRole {
    may_call: bool,
    may_serve: bool,
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS private_networks(id TEXT PRIMARY KEY,name TEXT UNIQUE,record TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS private_service_addresses(number INTEGER PRIMARY KEY AUTOINCREMENT,service TEXT NOT NULL UNIQUE);")?;
    Ok(())
}
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create { spec: NetworkSpec, network: Network },
    Remove { target: String, network: Network },
}
fn receipt(connection: &Connection, request: RequestId) -> Result<Option<Receipt>, StoreError> {
    let value = connection
        .query_row(
            "SELECT record FROM requests WHERE kind='private_network' AND request=?1",
            [request.to_string()],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    value
        .map(|s| serde_json::from_str(&s).map_err(StoreError::from))
        .transpose()
}
pub(super) fn network(connection: &Connection, target: &str) -> Result<Network, StoreError> {
    let value = connection
        .query_row(
            "SELECT record FROM private_networks WHERE name IS NOT NULL AND (id=?1 OR name=?1)",
            [target],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    value
        .map(|s| serde_json::from_str(&s).map_err(StoreError::from))
        .unwrap_or_else(|| {
            Err(StoreError::Conflict(format!(
                "private network not found: {target}"
            )))
        })
}
pub(super) fn validate_attachment(
    connection: &Connection,
    attachment: Option<&Attachment>,
) -> Result<(), StoreError> {
    if let Some(attachment) = attachment {
        network(connection, &attachment.network.to_string())?
            .validate_attachment(attachment)
            .map_err(|e| StoreError::Conflict(e.to_string()))?;
    }
    Ok(())
}
impl ControllerStore {
    fn private_role(&self, instance: &Instance) -> Result<PrivateRole, StoreError> {
        let owner: Option<(String, String)> = self
            .connection
            .query_row(
                "SELECT w.record,i.creation_request FROM instances i JOIN
                workload_launches l ON l.request=i.creation_request JOIN workloads w ON
                w.id=l.workload WHERE i.id=?1",
                [instance.id.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((record, request)) = owner else {
            return Ok(PrivateRole {
                may_call: instance.publisher.is_none(),
                may_serve: instance.publisher.is_none(),
            });
        };
        let workload: Workload = serde_json::from_str(&record)?;
        if workload.state != Lifecycle::Active {
            return Ok(PrivateRole::default());
        }
        let request: RequestId = request.parse().map_err(|error| {
            StoreError::Conflict(format!("invalid private workload launch: {error}"))
        })?;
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
                            crate::workload::UpdatePhase::Preparing { .. }
                                | crate::workload::UpdatePhase::Starting { .. }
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
    /// Inspect retained membership and current backend eligibility.
    pub fn inspect_private_network(&self, target: &str) -> Result<Inspection, StoreError> {
        let network = self.private_network(target)?;
        let instances = self.list()?;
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
                    name: instance.spec.name.clone(),
                    attempt: instance.attempt,
                    worker: instance.worker,
                    active: crate::private_network::active(instance)
                        && roles[&instance.id].may_call,
                    ready: crate::private_network::ready(instance) && roles[&instance.id].may_serve,
                    attachment: attachment.clone(),
                    denial: if !crate::private_network::active(instance)
                        || !roles[&instance.id].may_call
                    {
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
                                        && crate::private_network::ready(backend)
                                        && roles[&backend.id].may_serve
                                        && backend.spec.private_network.as_ref().is_some_and(|a| {
                                            a.network == network.id
                                                && a.provide.contains(destination)
                                        })
                                })
                                .map(|backend| backend.id)
                                .collect();
                            let denial = if !crate::private_network::active(instance)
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
    ) -> Result<(NetworkId, ServiceId, ServicePort), StoreError> {
        let source = self.get(&request.instance.to_string())?;
        // The owning worker checks its live local attempt before
        // asking. A job can connect before its first application observation
        // reaches the controller. Pending intent remains bound to that worker
        // and attempt; stopped, unknown, and superseded attempts still fail.
        let pending_observation = source.desired == DesiredState::Running
            && matches!(source.observed, ObservedState::Pending { .. });
        if source.attempt != request.attempt
            || source.worker != worker
            || !(crate::private_network::active(&source) || pending_observation)
            || !self.private_role(&source)?.may_call
        {
            return Err(StoreError::Conflict(
                "private caller attempt is not active on this worker".into(),
            ));
        }
        let attachment = source.spec.private_network.as_ref().ok_or_else(|| {
            StoreError::Conflict("caller has no private network attachment".into())
        })?;
        let network = self.private_network(&attachment.network.to_string())?;
        let service = network
            .services
            .iter()
            .find(|s| s.address == request.address && s.ports.contains(&request.port))
            .ok_or_else(|| {
                StoreError::Conflict("private destination is not a declared service port".into())
            })?;
        let binding = ServicePort {
            service: service.name.clone(),
            port: request.port,
        };
        if !attachment.allow.contains(&binding) {
            return Err(StoreError::Conflict(
                "private service access denied for this caller".into(),
            ));
        }
        Ok((network.id, service.id, binding))
    }

    /// Authorize a worker-owned caller and select a current ready backend.
    pub(crate) fn private_destination(
        &self,
        request: &ConnectRequest,
        worker: Option<NodeId>,
    ) -> Result<(ServiceId, Instance), StoreError> {
        let (service, targets) = self.private_destinations(request, worker)?;
        let target = targets.into_iter().next().ok_or_else(|| {
            StoreError::Conflict(
                "private service has no ready backend on a reachable worker".into(),
            )
        })?;
        Ok((service, target))
    }

    /// Ready candidates remain subject to current worker-session reachability.
    pub(crate) fn private_destinations(
        &self,
        request: &ConnectRequest,
        worker: Option<NodeId>,
    ) -> Result<(ServiceId, Vec<Instance>), StoreError> {
        let (network, service, binding) = self.private_source(request, worker)?;
        let caller = self.get(&request.instance.to_string())?.spec.egress;
        let mut instances = self.list()?;
        instances.sort_by_key(|i| i.id);
        let mut targets = Vec::new();
        let mut broader = false;
        for instance in instances {
            if instance.worker.is_some() == worker.is_some()
                && crate::private_network::ready(&instance)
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
        Ok((service, targets))
    }

    /// Revalidate a previously selected route without changing its backend.
    pub(crate) fn check_private_destination(
        &self,
        request: &ConnectRequest,
        worker: NodeId,
        service: ServiceId,
        target: InstanceId,
        attempt: AttemptId,
    ) -> Result<Instance, StoreError> {
        let (network, current, binding) = self.private_source(request, Some(worker))?;
        let instance = self.get(&target.to_string())?;
        if !self
            .get(&request.instance.to_string())?
            .spec
            .egress
            .covers(&instance.spec.egress)
        {
            return Err(broader_backend());
        }
        if current != service
            || instance.attempt != attempt
            || !crate::private_network::ready(&instance)
            || !self.private_role(&instance)?.may_serve
            || !instance
                .spec
                .private_network
                .as_ref()
                .is_some_and(|a| a.network == network && a.provide.contains(&binding))
        {
            return Err(StoreError::Conflict(
                "private route no longer authorizes this ready backend".into(),
            ));
        }
        Ok(instance)
    }

    /// Read an active network by immutable identity or current name.
    pub fn private_network(&self, target: &str) -> Result<Network, StoreError> {
        network(&self.connection, target)
    }
    /// List active network resources without exposing host paths.
    pub fn private_networks(&self) -> Result<Vec<Network>, StoreError> {
        let mut stmt = self
            .connection
            .prepare("SELECT record FROM private_networks WHERE name IS NOT NULL ORDER BY name")?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|s| serde_json::from_str(&s).map_err(StoreError::from))
            .collect()
    }
    /// Validate fixed attachment identities before acquisition or creation.
    pub(crate) fn validate_private_attachment(
        &self,
        attachment: Option<&Attachment>,
    ) -> Result<(), StoreError> {
        validate_attachment(&self.connection, attachment)
    }
    /// Allocate catalogue entries and addresses in the same commit as the receipt.
    pub fn create_private_network(
        &mut self,
        request: RequestId,
        spec: NetworkSpec,
    ) -> Result<Network, StoreError> {
        spec.validate()
            .map_err(|e| StoreError::Conflict(e.to_string()))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Create { spec: old, network } if old == spec => Ok(network),
                _ => Err(StoreError::Conflict(
                    "private network request ID was already used with different input".into(),
                )),
            };
        }
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM private_networks WHERE name=?1)",
            [spec.name.as_str()],
            |r| r.get(0),
        )?;
        if exists {
            return Err(StoreError::Conflict(
                "private network name is already in use".into(),
            ));
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM private_networks WHERE name IS NOT NULL",
            [],
            |r| r.get(0),
        )?;
        if count >= 128 {
            return Err(StoreError::Busy("private network catalogue is full"));
        }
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
                "INSERT INTO private_service_addresses(service) VALUES(?1)",
                [id.to_string()],
            )?;
            let number = tx.last_insert_rowid();
            if !(1..=65534).contains(&number) {
                return Err(StoreError::Busy(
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
            id: NetworkId::new(),
            name: spec.name.clone(),
            services,
        };
        tx.execute(
            "INSERT INTO private_networks(id,name,record) VALUES(?1,?2,?3)",
            params![
                network.id.to_string(),
                spec.name.as_str(),
                serde_json::to_string(&network)?
            ],
        )?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('private_network',?1,?2)",
            params![
                request.to_string(),
                serde_json::to_string(&Receipt::Create {
                    spec,
                    network: network.clone()
                })?
            ],
        )?;
        tx.commit()?;
        Ok(network)
    }
    /// Remove an unused network without releasing its identities or addresses.
    pub fn remove_private_network(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Network, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Remove {
                    target: old,
                    network,
                } if old == target => Ok(network),
                _ => Err(StoreError::Conflict(
                    "private network request ID was already used with different input".into(),
                )),
            };
        }
        let network = network(&tx, target)?;
        let attached: i64 = tx.query_row(
            "SELECT COUNT(*) FROM instances WHERE
            json_extract(record,'$.spec.private_network.network')=?1 AND
            json_extract(record,'$.observed.kind')<>'removed'",
            [network.id.to_string()],
            |r| r.get(0),
        )?;
        let pending: i64 = tx.query_row(
            "SELECT COUNT(*) FROM run_intents WHERE
            json_extract(record,'$.run.private_network.network')=?1 AND
            json_extract(record,'$.state.kind')='pending'",
            [network.id.to_string()],
            |r| r.get(0),
        )?;
        let declarations: i64 = tx.query_row(
            "SELECT COUNT(*) FROM workload_revisions r JOIN workloads w ON
            w.id=r.workload WHERE w.name IS NOT NULL AND
            json_extract(r.record,'$.spec.private_network.network')=?1",
            [network.id.to_string()],
            |r| r.get(0),
        )?;
        if attached + pending + declarations != 0 {
            return Err(StoreError::Conflict(
                "private network is still referenced by a retained instance, pending run, or workload".into(),
            ));
        }
        tx.execute(
            "UPDATE private_networks SET name=NULL WHERE id=?1",
            [network.id.to_string()],
        )?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('private_network',?1,?2)",
            params![
                request.to_string(),
                serde_json::to_string(&Receipt::Remove {
                    target: target.into(),
                    network: network.clone()
                })?
            ],
        )?;
        tx.commit()?;
        Ok(network)
    }
}

fn broader_backend() -> StoreError {
    StoreError::Conflict("private service backend has broader egress than its caller".into())
}

#[cfg(test)]
mod tests;
