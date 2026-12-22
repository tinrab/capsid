use std::{net::SocketAddr, time::Duration};

use capsid_authority::ControllerStatus;
use capsid_client::{Client, Result as ClientResult};
use capsid_cluster_protocol::{Grant, InitRequest, TokenRequest, sessions::Node};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_identity::{ControlTransport, Info};
use capsid_model::{
    CheckpointId, Instance, NodeId,
    access::Whoami,
    api::{ALL_PROJECTS, route},
    certificate::AcmeAccount,
    checkpoint::Checkpoint,
    cluster::Role,
    cluster_file::{ClusterFile, Host},
    edge::{Access, AllowEdge, Limits, PutRoute, Route, RouteSpec, Target},
};
use capsid_placement::node::Ingress;
use capsid_protocol::ContentDigest;
use serde::Serialize;

use crate::{cluster_up::host::Remote, wait};

// A new leader takes seconds; a controller that restarts on a slow host reads
// its log first.
const LEADER_TIMEOUT: Duration = Duration::from_secs(120);

// The host joins with the grant as soon as it gets it.
const GRANT_TTL_SECONDS: u32 = 900;

const API_ROUTE: &str = "api";

const PATH: &str = "/";

// The controllers this run may ask, by the names of their hosts.
#[derive(Default)]
pub(crate) struct Controllers(Vec<(String, Client)>);

impl Controllers {
    pub(crate) fn add(&mut self, remote: &Remote) -> Result<()> {
        self.0.push((remote.name.clone(), remote.client()?));
        Ok(())
    }

    pub(crate) fn remove(&mut self, name: &str) {
        self.0.retain(|(host, _)| host != name);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    // The controller that makes the cluster's changes, once one leads.
    pub(crate) async fn leader(&self) -> Result<Client> {
        wait::until(
            LEADER_TIMEOUT,
            async || {
                for (_, client) in &self.0 {
                    let status: Result<ControllerStatus> = client
                        .get(route::CLUSTER_CONTROLLERS)
                        .await
                        .map_err(Error::from);
                    if status.is_ok_and(|status| status.leader == Some(status.member)) {
                        return Ok(Some(client.clone()));
                    }
                }
                Ok(None)
            },
            || {
                "no controller of the cluster leads; look at journalctl -u capsid on them"
                    .to_owned()
            },
        )
        .await
    }

    // Waits until the controller on `name` votes and follows a leader, and
    // returns its node.
    pub(crate) async fn settle(&self, name: &str) -> Result<NodeId> {
        let client = self.client(name)?;
        wait::until(
            LEADER_TIMEOUT,
            async || {
                let status: Result<ControllerStatus> = client
                    .get(route::CLUSTER_CONTROLLERS)
                    .await
                    .map_err(Error::from);
                let settled = status.is_ok_and(|status| {
                    status.leader.is_some() && status.voters.contains(&status.member)
                });
                if !settled {
                    return Ok(None);
                }

                let whoami: Whoami = client.get(route::WHOAMI).await?;
                Ok(whoami.controller)
            },
            || format!("{name}: the controller did not become a voter of the cluster"),
        )
        .await
    }

    // The member number of the controller on `name`.
    pub(crate) async fn member(&self, name: &str) -> Result<ControllerStatus> {
        Ok(self.client(name)?.get(route::CLUSTER_CONTROLLERS).await?)
    }

    fn client(&self, name: &str) -> Result<&Client> {
        self.0
            .iter()
            .find(|(host, _)| host == name)
            .map(|(_, client)| client)
            .ok_or_else(|| Error::internal(format!("{name} is no controller")))
    }

    // Refuses controllers of different clusters in one file.
    pub(crate) async fn check_one_cluster(&self) -> Result<()> {
        self.leader().await?;
        let mut first = None;
        for (name, client) in &self.0 {
            let info: Info = client.get(route::CLUSTER).await?;
            if *first.get_or_insert(info.id) != info.id {
                return Err(Error::conflict(format!(
                    "{name} belongs to another cluster than the file's other controllers"
                )));
            }
        }
        Ok(())
    }
}

// Opens a controller to other hosts, unless a run before this one did.
pub(crate) async fn initialize(client: &Client, endpoint: SocketAddr) -> Result<()> {
    let request = InitRequest {
        endpoint: endpoint.try_into()?,
        libp2p: None,
        control_transport: ControlTransport::Tcp,
        api_listen: None,
    };
    let _: Info = client.post(route::CLUSTER, &request).await?;
    Ok(())
}

pub(crate) async fn grant(leader: &Client, role: Role) -> Result<Grant> {
    let request = TokenRequest {
        role,
        ttl_seconds: GRANT_TTL_SECONDS,
    };
    Ok(leader.post(route::CLUSTER_TOKENS, &request).await?)
}

// What the file says of the cluster rather than of a host.
pub(crate) async fn configure(file: &ClusterFile, leader: &Client, edges: &[NodeId]) -> Result<()> {
    for &node in edges {
        let request = AllowEdge {
            node,
            allowed: true,
        };
        let _: AllowEdge = leader.post(route::CLUSTER_EDGES, &request).await?;
    }

    if let Some(acme) = &file.acme {
        let account: Option<AcmeAccount> = found(leader.get(route::ACME_ACCOUNT).await)?;
        let set = account.is_some_and(|account| {
            account.directory == acme.directory && account.contact == acme.email
        });
        if !set {
            let _: AcmeAccount = leader.post(route::ACME_ACCOUNT, &acme.spec()).await?;
        }
    }

    if let Some(api) = &file.api {
        let spec = RouteSpec {
            host: Some(api.host.clone()),
            path: PATH.to_owned(),
            target: Target::Api,
            access: Access::Public,
            sticky_header: None,
            limits: Limits::default(),
        };
        let path = route::edge_route(API_ROUTE);
        let route: Option<Route> = found(leader.get(&path).await)?;
        if route.is_none_or(|route| route.spec != spec) {
            let _: Route = leader.post(&path, &PutRoute { spec }).await?;
        }
    }
    Ok(())
}

fn found<T>(answer: ClientResult<T>) -> Result<Option<T>> {
    match answer.map_err(Error::from) {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.category() == Category::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

// The memory that only the Firecracker of the release before can restore.
#[derive(Debug, Default, Serialize)]
pub(crate) struct Stranded {
    // Names of sandboxes that sleep in a checkpoint of it.
    pub(crate) sandboxes: Vec<String>,

    pub(crate) checkpoints: Vec<CheckpointId>,
}

pub(crate) async fn stranded(leader: &Client, firecracker: &ContentDigest) -> Result<Stranded> {
    let every = leader.clone().in_project(Some(ALL_PROJECTS.to_owned()));
    let checkpoints: Vec<Checkpoint> = every.get(route::CHECKPOINTS).await?;
    let checkpoints: Vec<CheckpointId> = checkpoints
        .into_iter()
        .filter(|checkpoint| {
            checkpoint
                .manifest
                .as_ref()
                .is_some_and(|manifest| manifest.compatibility.firecracker.digest != *firecracker)
        })
        .map(|checkpoint| checkpoint.id)
        .collect();
    let instances: Vec<Instance> = every.get(route::INSTANCES).await?;
    let sandboxes = instances
        .into_iter()
        .filter(|instance| {
            instance.asleep()
                && instance
                    .sleep
                    .as_ref()
                    .is_some_and(|sleep| checkpoints.contains(&sleep.checkpoint))
        })
        .map(|instance| instance.spec.name.to_string())
        .collect();
    Ok(Stranded {
        sandboxes,
        checkpoints,
    })
}

pub(crate) async fn nodes(leader: &Client) -> Result<Vec<Node>> {
    Ok(leader.get(route::CLUSTER_NODES).await?)
}

// Refuses a worker that names a node at another address than its own: a host
// that was broken into could otherwise have another worker taken out in its
// place.
pub(crate) fn check_worker(nodes: &[Node], node: NodeId, host: &Host) -> Result<()> {
    let found = nodes
        .iter()
        .find(|found| found.id == node && found.role == Role::Worker)
        .ok_or_else(|| {
            Error::conflict(format!(
                "{} says it is node {node}, which is no worker of the cluster",
                host.name
            ))
        })?;
    match found.report.as_ref().and_then(|report| report.ingress) {
        Some(Ingress::Direct { endpoint, .. }) if endpoint.ip() != host.address => {
            Err(Error::conflict(format!(
                "{} says it is node {node}, which the cluster knows at {}",
                host.name,
                endpoint.ip()
            )))
        }
        _ => Ok(()),
    }
}

// The cluster's nodes that no host of the file is.
pub(crate) fn unlisted(nodes: &[Node], known: &[Option<NodeId>]) -> Vec<NodeId> {
    nodes
        .iter()
        .filter(|node| !node.lost && node.role != Role::Proxy)
        .map(|node| node.id)
        .filter(|id| !known.contains(&Some(*id)))
        .collect()
}
