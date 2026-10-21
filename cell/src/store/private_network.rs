//! Replay-safe private network catalogue. Tombstones reserve service addresses.
use super::*;
use crate::{
    domain::{NetworkId, ServiceId},
    private_network::{Network, NetworkSpec, Service},
};
use std::collections::BTreeMap;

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
    worker: Option<crate::domain::NodeId>,
) -> Result<(), StoreError> {
    if let Some(attachment) = attachment {
        if worker.is_some() {
            return Err(StoreError::Conflict(
                "private networking currently requires the local worker".into(),
            ));
        }
        network(connection, &attachment.network.to_string())?
            .validate_attachment(attachment)
            .map_err(|e| StoreError::Conflict(e.to_string()))?;
    }
    Ok(())
}
impl ControllerStore {
    /// Authorize a caller and select a currently ready local service backend.
    pub(crate) fn private_destination(
        &self,
        request: &crate::private_network::ConnectRequest,
    ) -> Result<(ServiceId, Instance), StoreError> {
        let source = self.get(&request.instance.to_string())?;
        if source.attempt != request.attempt
            || source.worker.is_some()
            || source.desired != DesiredState::Running
            || !matches!(
                source.observed,
                ObservedState::Running { .. }
                    | ObservedState::Pending {
                        stage: StartupStage::Application
                    }
            )
        {
            return Err(StoreError::Conflict(
                "private caller attempt is not active".into(),
            ));
        }
        let attachment = source.spec.private_network.as_ref().ok_or_else(|| {
            StoreError::Conflict("caller has no private network attachment".into())
        })?;
        let network = network(&self.connection, &attachment.network.to_string())?;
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
        let mut instances = self.list()?;
        instances.sort_by_key(|i| i.id);
        let target = instances
            .into_iter()
            .find(|instance| {
                instance.worker.is_none()
                    && instance.desired == DesiredState::Running
                    // The guest's readiness bit reports explicit probes only.
                    && (matches!(
                        instance.observed,
                        ObservedState::Running {
                            application_ready: true,
                            ..
                        }
                    ) || (instance.spec.process.readiness.is_none()
                        && matches!(instance.observed, ObservedState::Running { .. })))
                    && instance
                        .spec
                        .private_network
                        .as_ref()
                        .is_some_and(|a| a.network == network.id && a.provide.contains(&binding))
            })
            .ok_or_else(|| StoreError::Conflict("private service has no ready backend".into()))?;
        Ok((service.id, target))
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
        worker: Option<crate::domain::NodeId>,
    ) -> Result<(), StoreError> {
        validate_attachment(&self.connection, attachment, worker)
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

#[cfg(test)]
mod tests {
    use super::*;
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
            },
        )?;
        let mut connect = crate::private_network::ConnectRequest {
            instance: caller.id,
            attempt: caller.attempt,
            address: network.services[0].address,
            port: binding.port,
        };
        assert!(store.private_destination(&connect).is_err());
        store.observe(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: false,
            },
        )?;
        assert!(store.private_destination(&connect).is_err());
        store.observe(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
            },
        )?;
        assert_eq!(store.private_destination(&connect)?.1.id, backend.id);
        connect.port = 5433.try_into()?;
        assert!(
            store
                .private_destination(&connect)
                .err()
                .is_some_and(|error| error.to_string().contains("access denied"))
        );
        connect.port = binding.port;
        connect.attempt = AttemptId::new();
        assert!(store.private_destination(&connect).is_err());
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
        assert!(store.private_destination(&connect).is_err());
        connect.instance = caller.id;
        connect.attempt = caller.attempt;
        store.request(backend.id, RequestId::new(), OperationKind::Stop)?;
        assert!(store.private_destination(&connect).is_err());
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
        assert_eq!(store.private_destination(&connect)?.1.id, without_probe.id);
        assert!(
            store
                .validate_private_attachment(
                    caller.spec.private_network.as_ref(),
                    Some(crate::domain::NodeId::new())
                )
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn workload_declarations_pin_networks_before_launch_and_reject_unknown_references()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut store = ControllerStore::open(Path::new(":memory:"))?;
        let network = store.create_private_network(RequestId::new(), spec()?)?;
        let mut workload: crate::workload::Spec = serde_json::from_value(serde_json::json!({
            "name":"api", "kind":"service", "image":"hello", "egress":"none",
            "private_network":{"network":crate::domain::NetworkId::new(),"allow":["db:5432"]}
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
