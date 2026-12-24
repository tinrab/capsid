use std::{collections::BTreeMap, io::ErrorKind, iter, num::NonZeroU16, sync::Arc, time::Duration};

use capsid_attachment::{Destination, Operation, Ticket, direct::DirectAttachment};
use capsid_authority::Authority;
use capsid_cluster_protocol::{TokenRequest, WorkerProtocol};
use capsid_cluster_registry::Revoked;
use capsid_core::{Category, files, testing::Result, units::DAY_MS};
use capsid_durable_storage::Shards;
use capsid_error::Error;
use capsid_host::{StateRoot, net::write_frame, testing::free_address};
use capsid_identity::{ControlTransport, ControllerCredentials, Credentials, Membership};
use capsid_ledger_storage::{Ledgers, NoLedgerKeys};
use capsid_model::{
    AttemptId, DurableClassId, InstanceId, NodeId, ProjectId, ServiceId, TicketId, WorkloadId,
    cluster::Role,
    durable::ObjectCall,
    private_network::{Endpoint, Routes, ServeRoute},
    time::UnixMillis,
};
use capsid_proxy::ingress::Call;
use serde_json::json;
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time,
};
use tokio_rustls::client::TlsStream;

use crate::{
    Service,
    blobs::BlobHolders,
    edge::Shares,
    ingress_server::{self, Serving},
    ledgers::SegmentPeers,
    peer_streams::PeerStream,
    private_calls::CallCounter,
    private_services::RouteTable,
    replicas::ReplicaPeers,
    testing::Cluster,
    vouchers,
};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

const BETWEEN_WORKERS: [WorkerProtocol; 8] = [
    WorkerProtocol::PrivateService,
    WorkerProtocol::Edge,
    WorkerProtocol::Durable,
    WorkerProtocol::Replica,
    WorkerProtocol::Segment,
    WorkerProtocol::Ledger,
    WorkerProtocol::Checkpoint,
    WorkerProtocol::Blob,
];

pub(crate) fn serving_worker(root: &StateRoot) -> Result<Serving> {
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
pub(crate) fn cut_off_worker(node: NodeId) -> RouteTable {
    RouteTable {
        revoked: vec![Revoked {
            node,
            role: Role::Worker,
        }],
        ..RouteTable::default()
    }
}

// Two workers of one cluster, the second of which serves the first over TCP, and a
// proxy.
struct Pair {
    listener: TcpListener,

    here: StateRoot,

    caller: Membership,

    proxy: Membership,

    controller: ControllerCredentials,

    served: Membership,

    serving: Serving,
}

impl Pair {
    async fn create(directory: &StateRoot) -> Result<Self> {
        let controller = StateRoot::new(directory.join("controller"));
        let (caller, here, proxy) = (
            StateRoot::new(directory.join("caller")),
            StateRoot::new(directory.join("here")),
            StateRoot::new(directory.join("proxy")),
        );
        for root in [&controller, &caller, &here, &proxy] {
            files::private_directory(root)?;
        }
        let service = Service::new(
            controller.clone(),
            Authority::isolated(&controller.controller_db())?,
        );
        service
            .initialize(
                NodeId::new(),
                free_address()?.try_into()?,
                ControlTransport::Tcp,
            )
            .await?;
        for (root, role) in [
            (&caller, Role::Worker),
            (&here, Role::Worker),
            (&proxy, Role::Proxy),
        ] {
            let grant = service.token(TokenRequest::new(role, 900_000)).await?;
            capsid_membership::join(root, grant, None, role).await?;
        }
        service.shutdown().await;
        Ok(Self {
            listener: TcpListener::bind(("127.0.0.1", 0)).await?,
            caller: capsid_membership::load_membership(&caller, Role::Worker)?,
            served: capsid_membership::load_membership(&here, Role::Worker)?,
            proxy: capsid_membership::load_membership(&proxy, Role::Proxy)?,
            controller: ControllerCredentials::load(&controller)?,
            serving: serving_worker(&here)?,
            here,
        })
    }

    // The caller's connection for `protocol`, and what serves it.
    async fn connect(
        &self,
        protocol: WorkerProtocol,
    ) -> Result<(TlsStream<TcpStream>, JoinHandle<Result<(), Error>>)> {
        self.connect_with(protocol, Some(self.caller.credentials()))
            .await
    }

    async fn connect_with(
        &self,
        protocol: WorkerProtocol,
        credentials: Option<Credentials<'_>>,
    ) -> Result<(TlsStream<TcpStream>, JoinHandle<Result<(), Error>>)> {
        let mut client = capsid_identity::client(&self.caller.cluster, credentials)?;
        client.alpn_protocols = vec![protocol.alpn().to_vec()];
        let name = capsid_identity::worker_name(self.served.node()).try_into()?;
        let socket = TcpStream::connect(self.listener.local_addr()?).await?;
        let (incoming, _) = self.listener.accept().await?;
        let served = tokio::spawn(ingress_server::serve(
            self.here.clone(),
            incoming,
            None,
            Some(self.serving.clone()),
            None,
        ));
        let stream = tokio_rustls::TlsConnector::from(Arc::new(client))
            .connect(name, socket)
            .await?;
        Ok((stream, served))
    }

    async fn refused(served: JoinHandle<Result<(), Error>>) -> Result<Error> {
        Ok(time::timeout(ANSWER_TIMEOUT, served)
            .await??
            .err()
            .ok_or("a revoked worker was served")?)
    }
}

#[tokio::test]
async fn test_a_revoked_worker_loses_its_open_connections_and_gets_no_new_one() -> Result {
    let directory = tempfile::tempdir()?;
    let pair = Pair::create(&StateRoot::new(directory.path())).await?;
    let revoked = format!("worker {} was revoked", pair.caller.node());

    // A table that names somebody else leaves the connection alone.
    let (mut stream, served) = pair.connect(WorkerProtocol::Replica).await?;
    cut_off_worker(NodeId::new()).store(&pair.here)?;
    pair.serving.calls.routes_changed();
    let silence = time::timeout(Duration::from_millis(300), stream.read_u8()).await;
    assert!(silence.is_err(), "the worker closed the connection");
    assert!(!served.is_finished());

    cut_off_worker(pair.caller.node()).store(&pair.here)?;
    pair.serving.calls.routes_changed();
    assert_eq!(Pair::refused(served).await?.to_string(), revoked);
    assert!(
        time::timeout(ANSWER_TIMEOUT, stream.read_u8())
            .await?
            .is_err()
    );

    for protocol in BETWEEN_WORKERS {
        let (_stream, served) = pair.connect(protocol).await?;
        let error = Pair::refused(served).await?;
        assert_eq!(error.category(), Category::PermissionDenied);
        assert_eq!(error.to_string(), revoked);
    }
    Ok(())
}

// The far end of a request that this worker sent on to a guest elsewhere.
#[tokio::test]
async fn test_a_stream_to_a_worker_breaks_once_it_is_revoked() -> Result {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path().join("here"));
    files::private_directory(&root)?;
    let (calls, node) = (CallCounter::default(), NodeId::new());
    let (near, mut far) = io::duplex(64);
    let mut stream = PeerStream::new(Box::new(near), &root, &calls, node);
    cut_off_worker(NodeId::new()).store(&root)?;
    calls.routes_changed();
    far.write_u8(7).await?;
    assert_eq!(stream.read_u8().await?, 7);
    stream.write_u8(8).await?;

    let reading = tokio::spawn(async move {
        let read = stream.read_u8().await;
        (read, stream.write_u8(9).await)
    });
    cut_off_worker(node).store(&root)?;
    calls.routes_changed();
    let (read, written) = time::timeout(ANSWER_TIMEOUT, reading).await??;
    for refused in [read.err(), written.err()] {
        let refused = refused.ok_or("the stream outlived the revocation")?;
        assert_eq!(refused.kind(), ErrorKind::ConnectionAborted);
    }
    Ok(())
}

// What a worker that was taken over can ask of another: a private service that
// doesn't admit its sandboxes, and the replicas and durables behind the edges'
// routes.
#[tokio::test]
async fn test_a_worker_reaches_no_guest_that_the_routes_do_not_open_to_it() -> Result {
    let directory = tempfile::tempdir()?;
    let pair = Pair::create(&StateRoot::new(directory.path())).await?;
    let port = NonZeroU16::new(80).ok_or("a zero port")?;
    let backend = Endpoint {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        node: pair.served.node(),
    };
    let service = ServiceId::new();
    let admitted = Endpoint {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        node: NodeId::new(),
    };
    RouteTable {
        routes: Routes {
            serves: vec![ServeRoute {
                backend,
                service,
                port,
                callers: vec![admitted],
                http: Vec::new(),
                identities: BTreeMap::new(),
            }],
            ..Routes::default()
        },
        ..RouteTable::default()
    }
    .store(&pair.here)?;
    let private = |service| {
        json!({
            "source": {
                "instance": admitted.instance,
                "attempt": admitted.attempt,
                "address": "10.1.0.1",
                "port": port,
            },
            "service": service,
            "backend": backend.instance,
            "attempt": backend.attempt,
        })
    };
    let durable = ObjectCall {
        class: DurableClassId::new(),
        shard: 0,
        generation: 1,
        key: "a".to_owned(),
    };
    for (protocol, call, reason) in [
        // It says it is the sandbox that the service admits.
        (
            WorkerProtocol::PrivateService,
            private(service),
            "this worker's private routes do not admit the caller",
        ),
        (
            WorkerProtocol::PrivateService,
            private(ServiceId::new()),
            "this worker's private routes have no such ready backend",
        ),
        (
            WorkerProtocol::Edge,
            json!({"kind": "replica", "backend": backend, "port": port}),
            "the worker may not be an edge",
        ),
        (
            WorkerProtocol::Edge,
            json!({"kind": "durable", "call": durable}),
            "the worker may not be an edge",
        ),
    ] {
        let (mut stream, served) = pair.connect(protocol).await?;
        write_frame(&mut stream, &call).await?;
        let error = Pair::refused(served).await?;
        assert_eq!(error.category(), Category::PermissionDenied);
        assert_eq!(error.to_string(), reason);
    }
    Ok(())
}

#[tokio::test]
async fn test_only_an_attachment_goes_without_a_certificate() -> Result {
    let directory = tempfile::tempdir()?;
    let pair = Pair::create(&StateRoot::new(directory.path())).await?;
    for protocol in iter::once(WorkerProtocol::Ingress).chain(BETWEEN_WORKERS) {
        let (_stream, served) = pair.connect_with(protocol, None).await?;
        let error = Pair::refused(served).await?;
        assert_eq!(error.category(), Category::PermissionDenied);
        assert_eq!(
            error.to_string(),
            "a connection to a worker needs a client certificate"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_only_proxies_and_controllers_ask_for_published_ports_and_for_nothing_else() -> Result
{
    let directory = tempfile::tempdir()?;
    let pair = Pair::create(&StateRoot::new(directory.path())).await?;
    RouteTable::default().store(&pair.here)?;
    let refusal = |role, protocol| format!("a {role} may not connect to a worker for {protocol}");
    let others = [
        (Role::Proxy, pair.proxy.credentials()),
        (Role::Controller, pair.controller.member()),
    ];
    for (role, credentials) in others {
        for protocol in BETWEEN_WORKERS {
            let (_stream, served) = pair.connect_with(protocol, Some(credentials)).await?;
            let error = Pair::refused(served).await?;
            assert_eq!(error.to_string(), refusal(role, protocol));
        }

        let ingress = WorkerProtocol::Ingress;
        let (mut stream, served) = pair.connect_with(ingress, Some(credentials)).await?;
        let call = Call {
            workload: WorkloadId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
            port: NonZeroU16::MIN,
        };
        write_frame(&mut stream, &call).await?;
        assert_eq!(
            Pair::refused(served).await?.to_string(),
            "this worker has no such published port"
        );
    }

    let (_stream, served) = pair.connect(WorkerProtocol::Ingress).await?;
    assert_eq!(
        Pair::refused(served).await?.to_string(),
        refusal(Role::Worker, WorkerProtocol::Ingress)
    );
    Ok(())
}

#[test]
fn test_a_removed_controller_vouches_for_nothing() -> Result {
    let cluster = Cluster::create()?;
    let (identity, signatory) = (&cluster.identity, cluster.authority.signatory());
    let now = UnixMillis::now();
    let attachment = DirectAttachment {
        proxy: NodeId::new(),
        ticket: Ticket {
            id: TicketId::new(),
            target: Destination::Worker {
                project: ProjectId::DEFAULT,
                node: NodeId::new(),
            },
            operation: Operation::Tcp {
                port: NonZeroU16::MIN,
            },
        },
    };
    let voucher = signatory.sign(attachment, Vec::new(), now, Duration::from_mins(1))?;
    let directory = tempfile::tempdir()?;
    let worker = StateRoot::new(directory.path());
    let open = || vouchers::open::<DirectAttachment>(&worker, &identity.info, &voucher, None);
    assert!(open().is_ok());

    let mut table = cut_off_worker(identity.node);
    table.store(&worker)?;
    assert!(open().is_ok(), "the worker on its host was revoked, not it");
    table.revoked[0].role = Role::Controller;
    table.store(&worker)?;
    assert_eq!(
        open().err().map(|error| error.to_string()),
        Some(format!("controller {} was revoked", identity.node))
    );
    Ok(())
}

#[test]
fn test_the_registry_names_who_was_revoked_for_as_long_as_a_certificate_lasts() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let (worker, proxy, forgotten) = (cluster.worker()?, cluster.proxy()?, cluster.worker()?);
    let now = UnixMillis::now();
    assert_eq!(registry.list_revoked(now)?, []);

    registry.revoke(worker.node, now)?;
    registry.revoke(proxy.node, now)?;
    registry.forget(forgotten.node, now)?;
    let mut expected = [
        (worker.node, Role::Worker),
        (proxy.node, Role::Proxy),
        (forgotten.node, Role::Worker),
    ]
    .map(|(node, role)| Revoked { node, role });
    expected.sort_by_key(|revoked| revoked.node.to_string());
    assert_eq!(registry.list_revoked(now)?, expected);
    assert_eq!(registry.list_revoked(now.after(DAY_MS))?, []);
    Ok(())
}
