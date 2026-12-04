use std::{collections::BTreeSet, net::SocketAddr, num::NonZeroU64, path::Path};

use capsid_host::StateLayout;
use capsid_identity::{Certificate, ControlTransport, Identity, PeerDigest, SigningRequest};
use capsid_model::{
    AgentId, AgentTag, NodeId, Runtime,
    cluster::{Endpoint, Role, WorkerSession},
    time::UnixMillis,
    versions,
};
use capsid_authority::Authority;
use capsid_store::ControllerStore;
use capsid_placement::node::{Capability, Capacity, Report};

use capsid_cluster_protocol::{Enrollment, Grant, sessions::{Connect, Heartbeat}};
use super::initialize;
use capsid_cluster_registry::Registry;
use capsid_error::{Error, Result};

const LOOPBACK: &str = "127.0.0.1:19000";

const CONTROLLER: &str = "127.0.0.1:39999";

pub fn bootstrap(node: NodeId, endpoint: Endpoint) -> Result<Identity> {
    Ok(capsid_identity::bootstrap(
        node,
        endpoint,
        UnixMillis::now(),
    )?)
}

pub fn authority() -> Result<Identity> {
    let address: SocketAddr = LOOPBACK
        .parse()
        .map_err(|error| Error::internal("test endpoint").with_source(error))?;
    bootstrap(NodeId::new(), Endpoint::try_from(address)?)
}

pub fn enrollment(grant: &Grant, node: NodeId, role: Role) -> Result<Enrollment> {
    Ok(Enrollment {
        cluster: grant.cluster.id,
        node,
        role,
        token: grant.token.clone(),
        csr: SigningRequest::generate()?.csr,
    })
}

pub fn enroll(
    registry: &mut Registry,
    role: Role,
    current: UnixMillis,
) -> Result<Certificate> {
    let grant = registry.token(role, 900, current)?;
    registry.enroll(&enrollment(&grant, NodeId::new(), role)?, current)
}

// A bootstrapped controller over a fresh state directory.
pub struct Cluster {
    pub authority: Authority,
    pub root: tempfile::TempDir,
    pub identity: Identity,
}

// An enrolled node and the digest of the certificate the controller issued to it.
pub struct Member {
    pub node: NodeId,
    pub peer: PeerDigest,
}

// An enrolled worker with an open session and one accepted heartbeat.
pub struct ConnectedWorker {
    pub member: Member,
    pub epoch: NonZeroU64,
    pub session: WorkerSession,
    pub heartbeat: Heartbeat,
}

impl Cluster {
    pub fn create() -> Result<Self> {
        let address: SocketAddr = CONTROLLER
            .parse()
            .map_err(|error| Error::internal("test endpoint").with_source(error))?;
        Self::at(Endpoint::try_from(address)?)
    }

    pub fn at(endpoint: Endpoint) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let authority = Authority::isolated(&root.path().controller_db())?;
        let identity = initialize(
            root.path(),
            &authority,
            NodeId::new(),
            endpoint,
            ControlTransport::Tcp,
        )?;
        Ok(Self {
            authority,
            root,
            identity,
        })
    }

    pub fn path(&self) -> &Path {
        self.root.path()
    }

    pub fn registry(&self) -> Result<Registry> {
        Registry::open(&self.authority, self.identity.clone())
    }

    pub fn store(&self) -> Result<ControllerStore> {
        Ok(ControllerStore::open(&self.authority)?)
    }

    pub fn worker(&self) -> Result<Member> {
        self.member(Role::Worker)
    }

    pub fn proxy(&self) -> Result<Member> {
        self.member(Role::Proxy)
    }

    pub fn member(&self, role: Role) -> Result<Member> {
        let mut registry = self.registry()?;
        let node = NodeId::new();
        let current = UnixMillis::now();
        let grant = registry.token(role, 900, current)?;
        let certificate = registry.enroll(&enrollment(&grant, node, role)?, current)?;
        Ok(Member {
            node,
            peer: certificate.member.certificate_sha256,
        })
    }

    // Opens the next controller epoch and connects a new worker in it.
    pub fn connected_worker(&self, report: Report) -> Result<ConnectedWorker> {
        let epoch = self.registry()?.next_controller_epoch()?;
        self.connect_worker(epoch, report)
    }

    // Enrolls a worker and connects it in `epoch` with the report's boot ID;
    // the report is sent as the session's first heartbeat under the new node ID.
    pub fn connect_worker(
        &self,
        epoch: NonZeroU64,
        mut report: Report,
    ) -> Result<ConnectedWorker> {
        let member = self.worker()?;
        let mut registry = self.registry()?;
        let current = UnixMillis::now();
        let session = registry
            .connect(
                &member.peer,
                &Connect {
                    protocol: versions::CLUSTER_PROTOCOL,
                    agent: AgentTag {
                        id: AgentId::new(),
                        generation: NonZeroU64::MIN,
                    },
                    boot_id: report.boot_id.clone(),
                    last_controller_epoch: 0,
                },
                epoch,
                current,
            )?
            .session;
        report.id = member.node;
        let heartbeat = Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence: NonZeroU64::MIN,
            report,
        };
        registry.heartbeat(
            &member.peer,
            &heartbeat,
            epoch,
            current,
            capsid_host::boot_time()?.ms,
        )?;
        Ok(ConnectedWorker {
            member,
            epoch,
            session,
            heartbeat,
        })
    }
}
