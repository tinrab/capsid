use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    os::unix::net::UnixStream,
    time::Instant,
};

use capsid_client::Stream;
use capsid_cluster_registry::Registry;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{self, read_frame, write_frame},
};
use capsid_model::{AttemptId, InstanceId, NodeId, WorkloadId, cluster::Role};
use capsid_protocol::forwarding;
use capsid_proxy::{
    backend::Backend,
    ingress::PortRequest,
    routes::{self, PortProxies},
};
use capsid_runtime::Purpose;
use capsid_store::ControllerStore;
use serde::{Deserialize, Serialize};
use tokio::{net::UnixStream as TokioUnixStream, task};
use tokio_rustls::server::TlsStream;

use crate::{ingress_server::Ends, private_services::RouteTable};

// Who may open the published ports of the cluster's services.
#[derive(Default)]
pub(crate) struct Openers {
    controllers: BTreeSet<NodeId>,

    proxies: PortProxies,
}

impl Openers {
    pub(crate) fn read(registry: &Registry, now: Instant) -> Result<Self> {
        Ok(Self {
            controllers: registry.controller_nodes()?,
            proxies: routes::admitted(registry, now)?,
        })
    }
}

// The published ports on one worker, and the hosts it takes their connections
// from.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Published {
    // Their publishers open every port.
    controllers: BTreeSet<NodeId>,

    replicas: Vec<PublishedReplica>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishedReplica {
    workload: WorkloadId,

    instance: InstanceId,

    attempt: AttemptId,

    // The proxies of each port.
    ports: BTreeMap<NonZeroU16, BTreeSet<NodeId>>,
}

impl Published {
    pub(crate) fn compile(
        store: &ControllerStore,
        openers: &Openers,
        node: NodeId,
    ) -> Result<Self> {
        let replicas: Vec<_> = store
            .list_published_instances(node)?
            .into_iter()
            .map(|(workload, instance)| PublishedReplica {
                workload,
                instance: instance.id,
                attempt: instance.attempt,
                ports: instance
                    .spec
                    .published_ports
                    .iter()
                    .map(|port| {
                        let proxies = openers.proxies.get(&(workload, port.guest_port));
                        (port.guest_port, proxies.cloned().unwrap_or_default())
                    })
                    .collect(),
            })
            .collect();
        let controllers = if replicas.is_empty() {
            BTreeSet::new()
        } else {
            openers.controllers.clone()
        };
        Ok(Self {
            controllers,
            replicas,
        })
    }

    fn admit(&self, from: NodeId, role: Role, request: &PortRequest) -> Result<()> {
        let proxies = self
            .replicas
            .iter()
            .find(|replica| {
                replica.workload == request.workload
                    && replica.instance == request.instance
                    && replica.attempt == request.attempt
            })
            .and_then(|replica| replica.ports.get(&request.port))
            .ok_or_else(|| Error::denied("this worker has no such published port"))?;
        let admitted = match role {
            Role::Controller => self.controllers.contains(&from),
            Role::Proxy => proxies.contains(&from),
            Role::Worker => false,
        };
        if !admitted {
            return Err(Error::denied(format!(
                "this worker's table does not let {role} {from} open the port"
            )));
        }
        Ok(())
    }
}

// Carries a proxy's or a publisher's connection to the port it names. One that is
// open outlives a change of the table, so that a replica can drain.
pub(crate) async fn incoming<T>(root: StateRoot, ends: Ends, mut stream: TlsStream<T>) -> Result<()>
where
    T: Stream + 'static,
{
    let request: PortRequest = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "a published port's request",
        read_frame(&mut stream),
    )
    .await??;
    let attempt = request.attempt;
    let guest = task::spawn_blocking(move || {
        RouteTable::require(&root)?
            .published
            .admit(ends.from, ends.role, &request)?;
        guest(&root, ends.here, &request)
    })
    .await??;
    let mut guest = TokioUnixStream::from_std(guest)?;
    write_frame(&mut stream, &forwarding::Response::new(attempt, true)).await?;
    Ok(net::relay(&mut stream, &mut guest).await?)
}

fn guest(root: &StateRoot, node: NodeId, request: &PortRequest) -> Result<UnixStream> {
    let backend = Backend {
        node,
        instance: request.instance,
        attempt: request.attempt,
        port: request.port,
        attached: false,
        unready: false,
    };
    backend.open(root, |running| {
        let published = &running.instance.spec.published_ports;
        if running.instance.publisher != Some(request.workload)
            || !published.iter().any(|port| port.guest_port == request.port)
            || running.config.publisher != Some(request.workload)
            || !matches!(running.config.purpose, Purpose::Application)
        {
            return Err(Error::denied(
                "the instance here does not publish the port for that service",
            ));
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_port_opens_only_for_the_hosts_in_the_table_and_for_the_attempt_it_names() -> Result {
        let (controller, proxy, stranger) = (NodeId::new(), NodeId::new(), NodeId::new());
        let (open, unpublished) = (8080.try_into()?, 8081.try_into()?);
        let replica = PublishedReplica {
            workload: WorkloadId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
            ports: BTreeMap::from([(open, BTreeSet::from([proxy]))]),
        };
        let request = PortRequest {
            workload: replica.workload,
            instance: replica.instance,
            attempt: replica.attempt,
            port: open,
        };
        let table = Published {
            controllers: BTreeSet::from([controller]),
            replicas: vec![replica],
        };
        table.admit(proxy, Role::Proxy, &request)?;
        table.admit(controller, Role::Controller, &request)?;
        for (from, role) in [
            (stranger, Role::Proxy),
            (stranger, Role::Controller),
            (controller, Role::Proxy),
            (proxy, Role::Controller),
            (proxy, Role::Worker),
        ] {
            assert!(table.admit(from, role, &request).is_err(), "{role} {from}");
        }

        let changed = [
            PortRequest {
                port: unpublished,
                ..request.clone()
            },
            PortRequest {
                attempt: AttemptId::new(),
                ..request.clone()
            },
            PortRequest {
                workload: WorkloadId::new(),
                ..request.clone()
            },
        ];
        for request in changed {
            assert!(table.admit(proxy, Role::Proxy, &request).is_err());
        }

        let retired = Published {
            replicas: Vec::new(),
            ..table
        };
        assert!(retired.admit(proxy, Role::Proxy, &request).is_err());
        Ok(())
    }
}
