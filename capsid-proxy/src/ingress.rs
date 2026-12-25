use std::{collections::BTreeMap, num::NonZeroU16, sync::Arc};

use capsid_client::Attachment;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{read_frame, write_frame},
};
use capsid_identity::{ControllerCredentials, Credentials, Identity, Info};
use capsid_membership::{load_membership, p2p};
use capsid_model::{
    AttemptId, InstanceId, NodeId, WorkloadId, cluster::Role, publication::PublicationTarget,
    versions,
};
use capsid_placement::node::Ingress;
use capsid_protocol::forwarding;
use capsid_publication::{
    PublisherState,
    routing::{Connecting, WorkerConnector, WorkerUpstream},
};
use serde::{Deserialize, Serialize};

// What a proxy or a publisher asks of a replica's worker for one connection.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortRequest {
    pub workload: WorkloadId,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub port: NonZeroU16,
}

// The worker of a replica, and how others reach it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerAddress {
    pub node: NodeId,

    pub ingress: Ingress,
}

// The workers of a service's replicas, which the leader writes for the publisher
// on its host.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Workers {
    schema_version: u32,

    replicas: BTreeMap<AttemptId, WorkerAddress>,
}

capsid_host::versioned!(Workers => versions::STATE_RECORD);

pub(crate) fn load_workers(
    root: &StateRoot,
    workload: WorkloadId,
) -> Result<BTreeMap<AttemptId, WorkerAddress>> {
    let held = capsid_host::read_record_optional::<Workers>(&root.publisher(workload).workers())?;
    Ok(held.map_or_else(BTreeMap::new, |workers| workers.replicas))
}

// Writes the workers of the replicas that the next route names. The publisher
// follows the current one until it has that, so its workers stay.
pub fn save_workers(
    root: &StateRoot,
    workload: WorkloadId,
    mut replicas: BTreeMap<AttemptId, WorkerAddress>,
) -> Result<()> {
    let held = load_workers(root, workload)?;
    let current = PublisherState::new(root, workload).read_route()?;
    for target in current.iter().flat_map(|route| &route.targets) {
        if let Some(address) = held.get(&target.attempt) {
            replicas.entry(target.attempt).or_insert(*address);
        }
    }

    if replicas == held {
        return Ok(());
    }

    let workers = Workers {
        schema_version: versions::STATE_RECORD,
        replicas,
    };
    Ok(capsid_host::atomic_json(
        &root.publisher(workload).workers(),
        &workers,
    )?)
}

// Whose certificate a connection to a replica's worker shows. It is read from the
// host's files for each connection.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Caller {
    Proxy,
    Publisher,
}

// Opens a publisher's connections to attempts through their workers.
pub struct Remotes;

impl WorkerConnector for Remotes {
    fn open(
        &self,
        root: &StateRoot,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Arc<dyn WorkerUpstream>> {
        let address = load_workers(root, workload)?
            .remove(&target.attempt)
            .filter(|address| address.node == node)
            .ok_or_else(|| Error::busy("the worker of a service's replica has no address yet"))?;
        Ok(Arc::new(Remote::new(
            root,
            Caller::Publisher,
            workload,
            target,
            address,
        )))
    }
}

// A published port behind the worker that runs its replica. The worker's own
// table says who may open it, so a connection needs no controller.
pub(crate) struct Remote {
    root: StateRoot,

    caller: Caller,

    workload: WorkloadId,

    target: PublicationTarget,

    address: WorkerAddress,
}

impl Remote {
    pub(crate) fn new(
        root: &StateRoot,
        caller: Caller,
        workload: WorkloadId,
        target: &PublicationTarget,
        address: WorkerAddress,
    ) -> Self {
        Self {
            root: root.clone(),
            caller,
            workload,
            target: target.clone(),
            address,
        }
    }

    async fn attach(&self, port: NonZeroU16) -> Result<Attachment> {
        match self.caller {
            Caller::Proxy => {
                let member = load_membership(&self.root, Role::Proxy)?;
                self.dial(&member.cluster, member.credentials(), port).await
            }
            Caller::Publisher => {
                let identity = Identity::load(&self.root)?;
                let held = ControllerCredentials::load(&self.root)?;
                self.dial(&identity.info, held.member(), port).await
            }
        }
    }

    async fn dial(
        &self,
        cluster: &Info,
        credentials: Credentials<'_>,
        port: NonZeroU16,
    ) -> Result<Attachment> {
        let request = PortRequest {
            workload: self.workload,
            instance: self.target.instance,
            attempt: self.target.attempt,
            port,
        };
        let mut remote = p2p::connect_worker(
            &self.root,
            cluster,
            credentials,
            (self.address.node, self.address.ingress),
            WorkerProtocol::Ingress,
        )
        .await?;
        write_frame(&mut remote, &request).await?;
        let accepted: forwarding::Response = read_frame(&mut remote).await?;
        accepted.verify(request.attempt).map_err(|error| {
            Error::denied("the replica's worker refused the connection").with_source(error)
        })?;
        Ok(remote)
    }
}

impl WorkerUpstream for Remote {
    fn connect(&self, port: NonZeroU16) -> Connecting<'_> {
        Box::pin(async move {
            capsid_host::with_deadline(
                forwarding::CONNECT_TIMEOUT,
                "worker ingress connection",
                self.attach(port),
            )
            .await?
        })
    }
}
