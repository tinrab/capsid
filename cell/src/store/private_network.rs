//! Replay-safe private network catalogue. Tombstones reserve service addresses.
use super::*;
use crate::{
    domain::{NetworkId, ServiceId},
    private_network::{Network, NetworkSpec, Service},
};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Default)]
struct PrivateRole {
    may_call: bool,
    may_serve: bool,
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS private_networks(id TEXT PRIMARY KEY,name TEXT UNIQUE,record TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS private_network_requests(request TEXT PRIMARY KEY,record TEXT NOT NULL);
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
            "SELECT record FROM private_network_requests WHERE request=?1",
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
    attachment: Option<&crate::private_network::Attachment>,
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
        let owner: Option<(String, String)> = self.connection.query_row(
            "SELECT w.record,i.creation_request FROM instances i JOIN workload_launches l ON l.request=i.creation_request JOIN workloads w ON w.id=l.workload WHERE i.id=?1",
            [instance.id.to_string()], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        let Some((record, request)) = owner else {
            return Ok(PrivateRole {
                may_call: instance.publisher.is_none(),
                may_serve: instance.publisher.is_none(),
            });
        };
        let workload: crate::workload::Workload = serde_json::from_str(&record)?;
        if workload.state != crate::workload::Lifecycle::Active {
            return Ok(PrivateRole::default());
        }
        let request: RequestId = request.parse().map_err(|error| {
            StoreError::Conflict(format!("invalid private workload launch: {error}"))
        })?;
        for replica in &workload.replicas {
            if matches!(replica.state, crate::workload::State::Bound { instance: id } if id == instance.id)
            {
                return Ok(PrivateRole {
                    may_call: true,
                    may_serve: true,
                });
            }
            // A candidate may need a database to start or become ready. Only
            // the promoted bound instance may receive private connections.
            let initial =
                replica.run_request == request && replica.state == crate::workload::State::Pending;
            let candidate = matches!(replica.state, crate::workload::State::Bound { .. })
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
    pub fn inspect_private_network(
        &self,
        target: &str,
    ) -> Result<crate::private_network::Inspection, StoreError> {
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
                Some(crate::private_network::Member {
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
                        Some(crate::private_network::Denial::CallerInactive)
                    } else if attachment.allow.is_empty() {
                        Some(crate::private_network::Denial::NoServicePermission)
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
                                Some(crate::private_network::Denial::CallerInactive)
                            } else if ready_backends.is_empty() {
                                Some(crate::private_network::Denial::NoReadyBackend)
                            } else {
                                None
                            };
                            crate::private_network::ConnectionStatus {
                                destination: destination.clone(),
                                ready_backends,
                                denial,
                            }
                        })
                        .collect(),
                })
            })
            .collect();
        Ok(crate::private_network::Inspection { network, members })
    }
    fn private_source(
        &self,
        request: &crate::private_network::ConnectRequest,
        worker: Option<crate::domain::NodeId>,
    ) -> Result<(NetworkId, ServiceId, crate::private_network::ServicePort), StoreError> {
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
        let binding = crate::private_network::ServicePort {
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
        request: &crate::private_network::ConnectRequest,
        worker: Option<crate::domain::NodeId>,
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
        request: &crate::private_network::ConnectRequest,
        worker: Option<crate::domain::NodeId>,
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
        request: &crate::private_network::ConnectRequest,
        worker: crate::domain::NodeId,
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
        attachment: Option<&crate::private_network::Attachment>,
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
                address: std::net::Ipv4Addr::new(198, 19, (number >> 8) as u8, number as u8),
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
            "INSERT INTO private_network_requests(request,record) VALUES(?1,?2)",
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
        let attached:i64=tx.query_row("SELECT COUNT(*) FROM instances WHERE json_extract(record,'$.spec.private_network.network')=?1 AND json_extract(record,'$.observed.kind')<>'removed'",[network.id.to_string()],|r|r.get(0))?;
        let pending:i64=tx.query_row("SELECT COUNT(*) FROM run_intents WHERE json_extract(record,'$.run.private_network.network')=?1 AND json_extract(record,'$.state.kind')='pending'",[network.id.to_string()],|r|r.get(0))?;
        let declarations:i64=tx.query_row("SELECT COUNT(*) FROM workload_revisions r JOIN workloads w ON w.id=r.workload WHERE w.name IS NOT NULL AND json_extract(r.record,'$.spec.private_network.network')=?1",[network.id.to_string()],|r|r.get(0))?;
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
            "INSERT INTO private_network_requests(request,record) VALUES(?1,?2)",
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
mod tests {
    use super::*;
    #[test]
    fn rollout_candidates_can_call_but_only_promoted_replicas_can_serve()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::workload::{AcquisitionState, Spec, State, UpdatePhase};
        let mut store = ControllerStore::open(Path::new(":memory:"))?;
        let network = store.create_private_network(RequestId::new(), spec()?)?;
        let definition: Spec = serde_json::from_value(serde_json::json!({
            "name":"database","kind":"service","image":"hello","egress":"none",
            "private_network":{"network":network.id,"provide":["db:5432"],"allow":["db:5432"]}
        }))?;
        let bind = |store: &mut ControllerStore,
                    revision: crate::domain::RevisionId,
                    request: RequestId|
         -> Result<Instance, Box<dyn std::error::Error>> {
            let revision = store.workload_revision(revision)?;
            let mut run = revision.spec.run(revision.id);
            run.name = format!("wl-{request}");
            let resolved: InstanceSpec = serde_json::from_value(serde_json::json!({
                "name":run.name,"image":"a".repeat(64),"argv":["application"],"env":{},
                "resources":crate::domain::ResourceLimits::default(),"private_network":revision.spec.private_network
            }))?;
            let source = store.request_revision_source(revision.id)?;
            let manifest = cell_image::ContentDigest::read(b"private rollout".as_slice())?;
            store.observe_revision_source(
                &source,
                AcquisitionState::Ready {
                    template: None,
                    manifest: manifest.clone(),
                    resolved: Box::new(resolved.clone()),
                },
            )?;
            let instance = store
                .create_run(request, NamedCreation { run, manifest }, resolved)?
                .instance;
            store.observe(
                instance.id,
                instance.attempt,
                ObservedState::Running {
                    application_ready: true,
                    readiness: None,
                },
            )?;
            Ok(store.get(&instance.id.to_string())?)
        };
        let workload = store.deploy_workload(RequestId::new(), definition.clone())?;
        let replica = &workload.replicas[0];
        let old = bind(&mut store, workload.revision, replica.run_request)?;
        store.observe_replica(
            workload.id,
            replica.id,
            &State::Pending,
            State::Bound { instance: old.id },
        )?;
        let port: std::num::NonZeroU16 = 5432.try_into()?;
        let request = |instance: &Instance| crate::private_network::ConnectRequest {
            instance: instance.id,
            attempt: instance.attempt,
            address: network.services[0].address,
            port,
        };
        assert_eq!(
            store.private_destination(&request(&old), None)?.1.id,
            old.id
        );
        let mut next = definition;
        next.command = vec!["replacement".into()];
        let updated = store.deploy_workload(RequestId::new(), next)?;
        let rollout = updated.replicas[0]
            .rollout
            .as_ref()
            .ok_or("missing rollout")?;
        let candidate = bind(
            &mut store,
            rollout.selection.revision,
            rollout.selection.run_request,
        )?;
        assert_eq!(
            store.private_destination(&request(&candidate), None)?.1.id,
            old.id
        );
        store.advance_rollout(
            workload.id,
            replica.id,
            rollout,
            UpdatePhase::Switching,
            Some(candidate.id),
        )?;
        assert_eq!(
            store.get(&old.id.to_string())?.desired,
            DesiredState::Running
        );
        assert!(store.private_destination(&request(&old), None).is_err());
        assert_eq!(
            store.private_destination(&request(&candidate), None)?.1.id,
            candidate.id
        );
        store.remove_workload("database", RequestId::new())?;
        assert!(
            store
                .private_destination(&request(&candidate), None)
                .is_err()
        );
        Ok(())
    }
    #[test]
    fn remote_routes_bind_source_worker_service_and_current_destination_attempt()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut store = ControllerStore::open(Path::new(":memory:"))?;
        let network = store.create_private_network(RequestId::new(), spec()?)?;
        let source_node = crate::domain::NodeId::new();
        let destination_node = crate::domain::NodeId::new();
        let make = |name: &str,
                    provide: Vec<&str>,
                    allow: Vec<&str>|
         -> Result<InstanceSpec, serde_json::Error> {
            serde_json::from_value(
                serde_json::json!({"name":name,"image":"a".repeat(64),"argv":["app"],"env":{},
                "resources":crate::domain::ResourceLimits::default(),"private_network":{"network":network.id,"provide":provide,"allow":allow}}),
            )
        };
        let source = store
            .create_on(
                RequestId::new(),
                make("source", vec![], vec!["db:5432"])?,
                Some(source_node),
            )?
            .instance;
        let target = store
            .create_on(
                RequestId::new(),
                make("target", vec!["db:5432"], vec![])?,
                Some(destination_node),
            )?
            .instance;
        store.observe(
            target.id,
            target.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
            },
        )?;
        let request = crate::private_network::ConnectRequest {
            instance: source.id,
            attempt: source.attempt,
            address: network.services[0].address,
            port: 5432.try_into()?,
        };
        assert!(store.private_destination(&request, None).is_err());
        assert!(
            store
                .private_destination(&request, Some(destination_node))
                .is_err()
        );
        let (service, selected) = store.private_destination(&request, Some(source_node))?;
        assert_eq!(selected.id, target.id);
        assert!(matches!(
            store.get(&source.id.to_string())?.observed,
            ObservedState::Pending { .. }
        ));
        store.check_private_destination(
            &request,
            source_node,
            service,
            target.id,
            target.attempt,
        )?;
        assert!(
            store
                .check_private_destination(
                    &request,
                    source_node,
                    ServiceId::new(),
                    target.id,
                    target.attempt
                )
                .is_err()
        );
        assert!(
            store
                .check_private_destination(
                    &request,
                    source_node,
                    service,
                    target.id,
                    AttemptId::new()
                )
                .is_err()
        );
        store.request(source.id, RequestId::new(), OperationKind::Stop)?;
        assert!(
            store
                .check_private_destination(
                    &request,
                    source_node,
                    service,
                    target.id,
                    target.attempt
                )
                .is_err()
        );
        Ok(())
    }
    fn spec() -> Result<NetworkSpec, std::io::Error> {
        Ok(NetworkSpec {
            name: "app".parse()?,
            services: vec!["db:5432".parse()?],
        })
    }
    #[test]
    fn authorization_checks_the_current_caller_network_port_and_ready_target()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut store = ControllerStore::open(Path::new(":memory:"))?;
        let mut definition = spec()?;
        definition.services.push("db:5433".parse()?);
        let network = store.create_private_network(RequestId::new(), definition)?;
        let binding: crate::private_network::ServicePort = "db:5432".parse()?;
        let make = |name: &str,
                    provide: Vec<_>,
                    allow: Vec<_>|
         -> Result<InstanceSpec, serde_json::Error> {
            serde_json::from_value(serde_json::json!({
                "name": name, "image":format!("sha256:{}", "a".repeat(64)), "argv":["app"], "env":{},
                "resources":crate::domain::ResourceLimits::default(),
                "private_network":{"network":network.id,"provide":provide,"allow":allow}
            }))
        };
        let caller = store
            .create(
                RequestId::new(),
                make("caller", vec![], vec![binding.clone()])?,
            )?
            .instance;
        let mut backend_spec = make("backend", vec![binding.clone()], vec![])?;
        backend_spec.process.readiness = Some(cell_protocol::ReadinessProbe::File {
            path: "/tmp/ready".into(),
        });
        let backend = store.create(RequestId::new(), backend_spec)?.instance;
        store.observe(
            caller.id,
            caller.attempt,
            ObservedState::Pending {
                stage: StartupStage::Application,
                reason: None,
            },
        )?;
        let mut connect = crate::private_network::ConnectRequest {
            instance: caller.id,
            attempt: caller.attempt,
            address: network.services[0].address,
            port: binding.port,
        };
        assert!(store.private_destination(&connect, None).is_err());
        store.observe(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: false,
            },
        )?;
        assert!(store.private_destination(&connect, None).is_err());
        store.observe(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
            },
        )?;
        assert_eq!(store.private_destination(&connect, None)?.1.id, backend.id);
        connect.port = 5433.try_into()?;
        assert!(
            store
                .private_destination(&connect, None)
                .err()
                .is_some_and(|error| error.to_string().contains("access denied"))
        );
        connect.port = binding.port;
        connect.attempt = AttemptId::new();
        assert!(store.private_destination(&connect, None).is_err());
        connect.attempt = caller.attempt;
        let outsider = store
            .create(RequestId::new(), make("outsider", vec![], vec![])?)?
            .instance;
        store.observe(
            outsider.id,
            outsider.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
            },
        )?;
        connect.instance = outsider.id;
        connect.attempt = outsider.attempt;
        assert!(store.private_destination(&connect, None).is_err());
        connect.instance = caller.id;
        connect.attempt = caller.attempt;
        store.request(backend.id, RequestId::new(), OperationKind::Stop)?;
        assert!(store.private_destination(&connect, None).is_err());
        let without_probe = store
            .create(RequestId::new(), make("no-probe", vec![binding], vec![])?)?
            .instance;
        store.observe(
            without_probe.id,
            without_probe.attempt,
            ObservedState::Running {
                application_ready: false,
                readiness: None,
            },
        )?;
        assert_eq!(
            store.private_destination(&connect, None)?.1.id,
            without_probe.id
        );
        let inspection = store.inspect_private_network("app")?;
        assert_eq!(inspection.members.len(), 4);
        let stopped = inspection
            .members
            .iter()
            .find(|m| m.instance == backend.id)
            .ok_or("missing retained backend")?;
        assert!(!stopped.active && !stopped.ready);
        let ready = inspection
            .members
            .iter()
            .find(|m| m.instance == without_probe.id)
            .ok_or("missing ready backend")?;
        assert!(ready.active && ready.ready);
        assert!(
            ready
                .attachment
                .provide
                .iter()
                .any(|p| p.to_string() == "db:5432")
        );

        store.validate_private_attachment(caller.spec.private_network.as_ref())?;
        Ok(())
    }

    #[test]
    fn workload_declarations_pin_networks_before_launch_and_reject_unknown_references()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut store = ControllerStore::open(Path::new(":memory:"))?;
        let network = store.create_private_network(RequestId::new(), spec()?)?;
        let mut workload: crate::workload::Spec = serde_json::from_value(serde_json::json!({
            "name":"api", "kind":"service", "image":"hello", "egress":"none",
            "private_network":{"network":NetworkId::new(),"allow":["db:5432"]}
        }))?;
        assert!(
            store
                .deploy_workload(RequestId::new(), workload.clone())
                .is_err()
        );
        assert!(store.workloads()?.is_empty());
        workload
            .private_network
            .as_mut()
            .ok_or("missing attachment")?
            .network = network.id;
        let selected = store.deploy_workload(RequestId::new(), workload)?;
        assert_eq!(
            store
                .workload_revision(selected.revision)?
                .spec
                .private_network
                .as_ref()
                .ok_or("missing attachment")?
                .network,
            network.id
        );
        assert!(
            store
                .remove_private_network("app", RequestId::new())
                .is_err()
        );
        Ok(())
    }
    #[test]
    fn catalogue_reopens_and_replays_without_reusing_names_or_addresses()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("controller.db");
        let create = RequestId::new();
        let remove = RequestId::new();
        let mut store = ControllerStore::open(&path)?;
        let first = store.create_private_network(create, spec()?)?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.create_private_network(create, spec()?)?, first);
        assert!(
            store
                .create_private_network(
                    create,
                    NetworkSpec {
                        name: "other".parse()?,
                        ..spec()?
                    }
                )
                .is_err()
        );
        assert!(
            store
                .create_private_network(RequestId::new(), spec()?)
                .is_err()
        );
        store.remove_private_network("app", remove)?;
        let second = store.create_private_network(RequestId::new(), spec()?)?;
        assert_ne!(first.id, second.id);
        assert_ne!(first.services[0].id, second.services[0].id);
        assert_ne!(first.services[0].address, second.services[0].address);
        assert_eq!(store.remove_private_network("app", remove)?, first);
        assert_eq!(store.private_network("app")?, second);
        assert_eq!(store.create_private_network(create, spec()?)?, first);
        assert!(store.private_network(&first.id.to_string()).is_err());
        Ok(())
    }
    #[test]
    fn invalid_attachments_do_not_reserve_instances_and_retained_attachments_block_removal()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&dir.path().join("controller.db"))?;
        let network = store.create_private_network(RequestId::new(), spec()?)?;
        let mut instance = InstanceSpec {
            workspaces: Vec::new(),
            private_network: Some(crate::private_network::Attachment {
                network: network.id,
                provide: vec!["db:5433".parse()?],
                allow: vec![],
            }),
            secret_environment: Default::default(),
            restart: Default::default(),
            auto_remove: false,
            mounts: vec![],
            egress: Default::default(),
            published_ports: vec![],
            name: "db".into(),
            image: format!("sha256:{}", "a".repeat(64)),
            argv: vec!["postgres".into()],
            env: Default::default(),
            process: Default::default(),
            resources: Default::default(),
        };
        assert!(store.create(RequestId::new(), instance.clone()).is_err());
        assert!(store.list()?.is_empty());
        if let Some(attachment) = &mut instance.private_network {
            attachment.provide = vec!["db:5432".parse()?];
        }
        store.create(RequestId::new(), instance)?;
        assert!(
            store
                .remove_private_network("app", RequestId::new())
                .is_err()
        );
        Ok(())
    }
}
