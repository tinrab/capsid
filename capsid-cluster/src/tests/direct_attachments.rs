use std::{
    net::IpAddr,
    num::NonZeroU64,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use capsid_host::net::{read_frame, write_frame};
use capsid_identity::{PeerDigest, SigningRequest};
use capsid_model::{
    AgentId, AgentTag, AttemptId, Category, InstanceId, cluster::Role, logs::LogStream,
    time::UnixMillis, versions,
};
use capsid_placement::node::{Capability, NodeAddress};

use capsid_attachment::direct::*;
use capsid_attachment::MAX_STREAMS_PER_NODE;
use crate::testing::Cluster;

use std::{sync::Arc, time::Instant};

use capsid_attachment::{Broker, Operation, Target};
use capsid_cluster_protocol::relay::Plan;
use capsid_error::Error;
use capsid_identity::ScopedGrant;
use capsid_membership::{p2p, peers};
use capsid_model::{ClusterId, NodeId, cluster::WorkerSession};
use uuid::Uuid;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;
use capsid_store::testing::reporting;
use capsid_error as error;

#[tokio::test]
async fn test_delegated_tls_certificate_rejects_a_substituted_outer_proxy() -> Result {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    let delegation = fixture.delegate(&broker, Box::new(()))?;
    let server = capsid_identity::server(&fixture.cluster.identity, UnixMillis::now())?;
    let client = capsid_identity::client(
        &fixture.cluster.identity.info,
        Some(delegation.credentials()),
    )?;
    let (client_socket, server_socket) = tokio::io::duplex(32 * 1024);
    let serving = async {
        let mut stream = tokio_rustls::TlsAcceptor::from(Arc::new(server))
            .accept(server_socket)
            .await?;
        let certificate = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|chain| chain.first())
            .ok_or_else(|| Error::internal("TLS client certificate missing"))?;
        for (node, role, allowed) in [
            (fixture.plan.proxy, Role::Proxy, true),
            (NodeId::new(), Role::Proxy, false),
            (fixture.plan.proxy, Role::Worker, false),
        ] {
            let origin = p2p::Origin::from_test_binding(peers::Binding {
                version: versions::CLUSTER_PROTOCOL,
                cluster: fixture.cluster.identity.info.id,
                node,
                role,
                peer: capsid_p2p::PeerId::random(),
                certificate_sha256: PeerDigest::of(b"a"),
                expires_at: UnixMillis::now() + Duration::from_secs(60),
                generation: 1,
                revoked: false,
            });
            let result = DirectGrant::read_from(Some(&origin), certificate.as_ref());
            if allowed {
                result?;
            } else {
                assert_eq!(
                    result.err().map(|error| error.category()),
                    Some(Category::PermissionDenied)
                );
            }
        }
        stream.write_u8(1).await?;
        Ok::<_, Error>(())
    };
    let connecting = async {
        let mut stream = tokio_rustls::TlsConnector::from(Arc::new(client))
            .connect(
                rustls::pki_types::ServerName::IpAddress(IpAddr::from([127, 0, 0, 1]).into()),
                client_socket,
            )
            .await?;
        assert_eq!(stream.read_u8().await?, 1);
        Ok::<_, Error>(())
    };
    let (served, connected) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(serving, connecting)
    })
    .await?;
    connected?;
    served?;
    Ok(())
}

struct Fixture {
    cluster: Cluster,
    plan: Plan,
}

impl Fixture {
    fn create() -> Result<Self> {
        let cluster = Cluster::create()?;
        let proxy = cluster.proxy()?;
        let worker = NodeId::new();
        let epoch = cluster.registry()?.next_controller_epoch()?;
        Ok(Self {
            plan: Plan {
                proxy: proxy.node,
                worker,
                agent: tag(1)?,
                peer: proxy.peer,
                destination: NodeAddress::Tcp {
                    endpoint: "127.0.0.1:45555".parse()?,
                },
                epoch,
            },
            cluster,
        })
    }

    fn delegate(&self, broker: &Arc<Broker>, scope: Box<dyn Send>) -> error::Result<Delegation> {
        self.delegate_holding(
            broker,
            Held {
                slot: Box::new(()),
                scope,
            },
        )
    }

    fn delegate_holding(&self, broker: &Arc<Broker>, held: Held) -> error::Result<Delegation> {
        broker.delegate(
            &self.cluster.identity,
            self.plan.clone(),
            Target {
                node: self.plan.worker,
                instance: InstanceId::new(),
                attempt: AttemptId::new(),
            },
            Operation::Attach {
                exec_id: Uuid::new_v4().to_string(),
                offset: 19,
            },
            held,
        )
    }

    fn request(&self, value: &Delegation) -> Result<DirectRequest> {
        let leaf = capsid_identity::certificates(&value.certificate)?.remove(0);
        Ok(DirectRequest {
            session: WorkerSession {
                cluster: self.cluster.identity.info.id,
                node: self.plan.worker,
                agent: tag(1)?,
                controller_epoch: self.plan.epoch,
            },
            ticket: value.ticket.id,
            certificate_sha256: PeerDigest::of(leaf.as_ref()),
            action: Action::Claim,
        })
    }
}

fn tag(generation: u64) -> Result<AgentTag> {
    Ok(AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(generation).ok_or_else(|| Error::internal("zero"))?,
    })
}

struct Scope(Arc<AtomicBool>);

impl Drop for Scope {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn test_delegation_certificate_binds_cluster_worker_instance_attempt_ticket_action_and_proxy_without_server_authority()
-> Result {
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    let value = fixture.delegate(&broker, Box::new(()))?;
    value.validate()?;
    let bytes = serde_json::to_vec(&value)?;
    for field in [
        "cluster", "node", "instance", "attempt", "ticket", "action", "proxy",
    ] {
        let mut changed: Delegation = serde_json::from_slice(&bytes)?;
        match field {
            "cluster" => changed.cluster.id = ClusterId::new(),
            "node" => changed.ticket.target.node = NodeId::new(),
            "instance" => changed.ticket.target.instance = InstanceId::new(),
            "attempt" => changed.ticket.target.attempt = AttemptId::new(),
            "ticket" => changed.ticket.id = Uuid::new_v4(),
            "action" => {
                changed.ticket.operation = Operation::Attach {
                    exec_id: Uuid::new_v4().to_string(),
                    offset: 20,
                }
            }
            "proxy" => changed.proxy = NodeId::new(),
            _ => unreachable!(),
        }
        assert!(changed.validate().is_err(), "changed {field} accepted");
    }
    let der = capsid_identity::certificates(&value.certificate)?.remove(0);
    let cert = capsid_identity::inspect(der.as_ref())?;
    assert!(cert.client_auth && !cert.server_auth);
    let ordinary = capsid_identity::sign(
        &fixture.cluster.identity,
        NodeId::new(),
        Role::Worker,
        &SigningRequest::generate()?.csr,
        UnixMillis::now(),
    )?;
    assert!(
        DirectGrant::read(capsid_identity::certificates(&ordinary.certificate)?[0].as_ref())
            .is_err()
    );
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_direct_tickets_claim_once_and_retain_scope_until_the_closed_response_drains() -> Result
{
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    let released = Arc::new(AtomicBool::new(false));
    let slot = Arc::new(AtomicBool::new(false));
    let value = fixture.delegate_holding(
        &broker,
        Held {
            slot: Box::new(Scope(Arc::clone(&slot))),
            scope: Box::new(Scope(Arc::clone(&released))),
        },
    )?;
    let mut request = fixture.request(&value)?;
    assert!(!broker.direct_apply(&request, false)?.ready);
    assert!(!released.load(Ordering::Acquire));
    request.action = Action::Check;
    assert!(broker.direct_apply(&request, true).is_err());
    request.action = Action::Claim;
    let certificate = request.certificate_sha256.clone();
    request.certificate_sha256 = PeerDigest::of(b"another certificate");
    assert!(broker.direct_apply(&request, true).is_err());
    request.certificate_sha256 = certificate;
    let node = request.session.node;
    request.session.node = NodeId::new();
    assert!(broker.direct_apply(&request, true).is_err());
    request.session.node = node;
    assert!(broker.direct_apply(&request, true)?.ready);
    assert!(broker.direct_apply(&request, true).is_err());
    request.action = Action::Check;
    let agent = request.session.agent;
    request.session.agent = tag(2)?;
    assert!(broker.direct_apply(&request, true).is_err());
    request.session.agent = agent;
    assert!(broker.direct_apply(&request, false).is_err());
    assert!(broker.direct_apply(&request, true)?.ready);
    assert!(
        broker
            .poll(
                request.session,
                &reporting(&[
                    Capability::RemoteCopy,
                    Capability::Management,
                    Capability::WorkspaceData,
                ]),
            )?
            .is_empty()
    );
    let usage = serde_json::to_value(broker.usage()?)?;
    assert_eq!(usage["delegated_streams"], 1);
    assert_eq!(usage["controller_streams"], 0);
    let cancel = broker
        .entries
        .lock()
        .map_err(|_| "lock")?
        .get(&value.ticket.id)
        .ok_or("missing ticket")?
        .cancel
        .clone();
    request.action = Action::Close;
    assert!(!slot.load(Ordering::Acquire));
    broker.direct_apply(&request, true)?;
    // The caller's slot returns at close; the scope waits for the drain.
    assert!(slot.load(Ordering::Acquire));
    assert!(!released.load(Ordering::Acquire));
    assert!(
        !cancel.is_cancelled(),
        "completion must not truncate queued TLS data"
    );
    let deadline = broker
        .entries
        .lock()
        .map_err(|_| "lock")?
        .get(&value.ticket.id)
        .ok_or("missing draining ticket")?
        .deadline;
    broker.direct_apply(&request, true)?;
    assert_eq!(
        broker
            .entries
            .lock()
            .map_err(|_| "lock")?
            .get(&value.ticket.id)
            .ok_or("missing draining ticket")?
            .deadline,
        deadline
    );
    request.action = Action::Check;
    assert!(broker.direct_apply(&request, true).is_err());
    request.action = Action::Claim;
    assert!(broker.direct_apply(&request, true).is_err());
    tokio::time::timeout(Duration::from_secs(4), cancel.cancelled()).await?;
    assert!(released.load(Ordering::Acquire));
    assert!(broker.direct_apply(&request, true).is_err());
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_unclaimed_expiry_and_controller_shutdown_release_management_scopes_without_a_client()
-> Result {
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    let expired = Arc::new(AtomicBool::new(false));
    let value = fixture.delegate(&broker, Box::new(Scope(Arc::clone(&expired))))?;
    broker
        .entries
        .lock()
        .map_err(|_| "lock")?
        .get_mut(&value.ticket.id)
        .ok_or("missing ticket")?
        .deadline = Instant::now();
    assert!(
        broker
            .direct_apply(&fixture.request(&value)?, true)
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while !expired.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let stopped = Arc::new(AtomicBool::new(false));
    fixture.delegate(&broker, Box::new(Scope(Arc::clone(&stopped))))?;
    broker.shutdown().await;
    assert!(stopped.load(Ordering::Acquire));
    Ok(())
}

#[tokio::test]
async fn test_direct_and_controller_channels_share_one_global_and_per_worker_capacity_bound()
-> Result {
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    for _ in 0..MAX_STREAMS_PER_NODE {
        fixture.delegate(&broker, Box::new(()))?;
    }
    assert_eq!(
        fixture
            .delegate(&broker, Box::new(()))
            .err()
            .ok_or("missing capacity error")?
            .category(),
        Category::Busy
    );
    assert_eq!(
        broker
            .open(
                Target {
                    node: fixture.plan.worker,
                    instance: InstanceId::new(),
                    attempt: AttemptId::new()
                },
                Operation::Logs {
                    offset: 0,
                    stream: LogStream::Application
                }
            )
            .await
            .err()
            .ok_or("legacy channel exceeded shared capacity")?
            .category(),
        Category::Busy
    );
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_draining_tickets_give_their_worker_capacity_to_the_next_operation() -> Result {
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    for _ in 0..MAX_STREAMS_PER_NODE {
        let value = fixture.delegate(&broker, Box::new(()))?;
        let mut request = fixture.request(&value)?;
        assert!(broker.direct_apply(&request, true)?.ready);
        request.action = Action::Close;
        broker.direct_apply(&request, true)?;
    }
    let usage = broker.usage()?;
    assert_eq!((usage.active, usage.draining), (0, MAX_STREAMS_PER_NODE));
    fixture.delegate(&broker, Box::new(()))?;
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_a_valid_control_check_can_take_five_seconds_without_expiring_its_active_ticket()
-> Result {
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    let released = Arc::new(AtomicBool::new(false));
    let value = fixture.delegate(&broker, Box::new(Scope(Arc::clone(&released))))?;
    let mut request = fixture.request(&value)?;
    broker.direct_apply(&request, true)?;
    // The transport permits a ten-second authorization request. Simulate a
    // response delayed within that budget while the independent reaper runs.
    tokio::time::sleep(Duration::from_secs(5)).await;
    request.action = Action::Check;
    assert!(broker.direct_apply(&request, true)?.ready);
    assert!(!released.load(Ordering::Acquire));
    request.action = Action::Close;
    broker.direct_apply(&request, true)?;
    assert!(!released.load(Ordering::Acquire));
    broker.shutdown().await;
    assert!(released.load(Ordering::Acquire));
    Ok(())
}

#[tokio::test]
async fn test_frame_write_flushes_buffered_transport_before_waiting_for_reply() -> Result {
    let (client, mut server) = tokio::io::duplex(1024);
    let mut client = tokio::io::BufWriter::new(client);
    let expected = serde_json::json!({"operation": "private-service"});
    write_frame(&mut client, &expected).await?;
    let received: serde_json::Value =
        tokio::time::timeout(Duration::from_millis(100), read_frame(&mut server)).await??;
    assert_eq!(received, expected);
    Ok(())
}
