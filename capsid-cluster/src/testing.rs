use std::{
    fs::Permissions, io, num::NonZeroU64, os::unix::fs::PermissionsExt, path::Path, sync::Arc,
};

use capsid_authority::Authority;
use capsid_cluster_protocol::{
    Enrollment, Grant, TokenRequest,
    sessions::{Connect, Heartbeat},
};
use capsid_cluster_registry::{Moment, Registry, Revoked};
use capsid_core::testing::Result;
use capsid_durable_storage::Shards;
use capsid_error::Error;
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{
    CERT_TTL, Certificate, CertificateAuthority, ControlTransport, Identity, PeerDigest,
    SigningRequest,
};
use capsid_ledger_storage::{Ledgers, NoLedgerKeys};
use capsid_model::{
    AgentId, AgentTag, NodeId,
    cluster::{Endpoint, Role, WorkerSession},
    time::UnixMillis,
    versions,
};
use capsid_placement::node::Report;
use capsid_store::ControllerStore;

use crate::{
    blobs::BlobHolders, bootstrap, edge::Shares, ingress_server::Serving, ledgers::SegmentPeers,
    private_calls::CallCounter, private_services::RouteTable, replicas::ReplicaPeers,
};

// A state directory that only this user can read, as a daemon wants its own.
pub(crate) fn state_directory() -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
}

// Creates the cluster of `state` and opens it to other hosts at `endpoint`.
pub(crate) fn initialize(
    state: &StateRoot,
    authority: &Authority,
    node: NodeId,
    endpoint: Endpoint,
    transport: ControlTransport,
) -> Result<Identity, Error> {
    bootstrap::initialize(state, authority, node)?;
    bootstrap::open(state, authority, endpoint, transport)
}

// The identity of a cluster whose registry a test doesn't need.
pub(crate) fn bootstrap(node: NodeId, endpoint: Endpoint) -> Result<Identity, Error> {
    Ok(capsid_identity::bootstrap(node, Some(endpoint), UnixMillis::now())?.0)
}

pub(crate) fn authority() -> Result<Identity, Error> {
    bootstrap(NodeId::new(), Endpoint::try_from(free_address()?)?)
}

pub(crate) fn enrollment(grant: &Grant, node: NodeId, role: Role) -> Result<Enrollment, Error> {
    Ok(Enrollment {
        cluster: grant.cluster.id,
        node,
        role,
        token: grant.token.clone(),
        csr: SigningRequest::generate()?.csr,
    })
}

pub(crate) fn enroll(
    registry: &mut Registry,
    role: Role,
    current: UnixMillis,
) -> Result<Certificate, Error> {
    let grant = registry.token(&TokenRequest::new(role, 900_000), current)?;
    registry.enroll(&enrollment(&grant, NodeId::new(), role)?, current)
}

// A certificate that the registry never saw, as one renewed after a snapshot.
pub(crate) fn unseen(
    ca: &CertificateAuthority,
    node: NodeId,
    role: Role,
    issued_at: UnixMillis,
) -> Result<Certificate> {
    let request = SigningRequest::generate()?;
    Ok(ca.sign(node, role, &request.csr, issued_at, CERT_TTL)?)
}

pub(crate) fn der(certificate: &Certificate) -> Result<Vec<u8>> {
    let [der] = capsid_identity::certificates(&certificate.certificate)?
        .try_into()
        .map_err(|_| "a member has one certificate")?;
    Ok(der.to_vec())
}

// What a worker without routes, shards, or ledgers serves from `root`.
pub(crate) fn serving(root: &StateRoot) -> Result<Serving> {
    Ok(Serving {
        calls: CallCounter::default(),
        shares: Shares::open(root.clone())?,
        shards: Shards::new(root.clone(), Arc::new(ReplicaPeers::new(root.clone()))),
        ledgers: Ledgers::new(
            root.clone(),
            Arc::new(SegmentPeers::new(root.clone())),
            Arc::new(NoLedgerKeys),
        ),
        holders: BlobHolders::new(root.clone()),
    })
}

// The table of a worker that has nothing but the news that `node` was revoked.
pub(crate) fn table_revoking(node: NodeId) -> RouteTable {
    RouteTable {
        revoked: vec![Revoked {
            node,
            role: Role::Worker,
        }],
        ..RouteTable::default()
    }
}

// A new agent that has started `generation` times.
pub(crate) fn tag(generation: u64) -> Result<AgentTag, Error> {
    Ok(AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(generation)
            .ok_or_else(|| Error::invalid("generation is zero"))?,
    })
}

// A bootstrapped controller over a fresh state directory.
pub(crate) struct Cluster {
    pub authority: Authority,

    pub root: tempfile::TempDir,

    pub identity: Identity,
}

// An enrolled node and the digest of the certificate the controller issued to it.
pub(crate) struct Member {
    pub node: NodeId,

    pub peer: PeerDigest,
}

// An enrolled worker with an open session and one accepted heartbeat.
pub(crate) struct ConnectedWorker {
    pub member: Member,

    pub epoch: NonZeroU64,

    pub session: WorkerSession,

    pub heartbeat: Heartbeat,
}

impl Cluster {
    pub(crate) fn create() -> Result<Self, Error> {
        Self::at(Endpoint::try_from(free_address()?)?)
    }

    pub(crate) fn at(endpoint: Endpoint) -> Result<Self, Error> {
        let root = state_directory()?;
        let state = StateRoot::new(root.path());
        let authority = Authority::isolated(&state.controller_db())?;
        let identity = initialize(
            &state,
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

    pub(crate) fn path(&self) -> &Path {
        self.root.path()
    }

    pub(crate) fn registry(&self) -> Result<Registry, Error> {
        Registry::open(&self.authority, self.identity.clone())
    }

    pub(crate) fn store(&self) -> Result<ControllerStore, Error> {
        Ok(ControllerStore::open(&self.authority)?)
    }

    pub(crate) fn worker(&self) -> Result<Member, Error> {
        self.member(Role::Worker)
    }

    pub(crate) fn proxy(&self) -> Result<Member, Error> {
        self.member(Role::Proxy)
    }

    pub(crate) fn member(&self, role: Role) -> Result<Member, Error> {
        let mut registry = self.registry()?;
        let node = NodeId::new();
        let current = UnixMillis::now();
        let grant = registry.token(&TokenRequest::new(role, 900_000), current)?;
        let certificate = registry.enroll(&enrollment(&grant, node, role)?, current)?;
        Ok(Member {
            node,
            peer: certificate.member.certificate_sha256,
        })
    }

    // Opens the next controller epoch and connects a new worker in it.
    pub(crate) fn connected_worker(&self, report: Report) -> Result<ConnectedWorker, Error> {
        let epoch = self.registry()?.next_controller_epoch()?;
        self.connect_worker(epoch, report)
    }

    // Enrolls a worker and connects it in `epoch` with the report's boot ID;
    // the report is sent as the session's first heartbeat under the new node ID.
    pub(crate) fn connect_worker(
        &self,
        epoch: NonZeroU64,
        mut report: Report,
    ) -> Result<ConnectedWorker, Error> {
        let member = self.worker()?;
        let mut registry = self.registry()?;
        let now = Moment::now()?;
        let session = registry
            .connect(
                &member.peer,
                &Connect {
                    protocol: versions::CLUSTER_PROTOCOL,
                    agent: tag(1)?,
                    boot_id: report.boot_id,
                    last_controller_epoch: 0,
                },
                epoch,
                now,
            )?
            .session;
        report.id = member.node;
        let heartbeat = Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence: NonZeroU64::MIN,
            report,
        };
        registry.heartbeat(&member.peer, &heartbeat, epoch, now, Vec::new())?;
        Ok(ConnectedWorker {
            member,
            epoch,
            session,
            heartbeat,
        })
    }
}
