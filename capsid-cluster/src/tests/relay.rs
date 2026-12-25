use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_cluster_protocol::{
    relay::{RelayAssignment, RelayPoll},
    sessions::Heartbeat,
};
use capsid_cluster_registry::{Moment, relay::*};
use capsid_core::testing::Result;
use capsid_error::Error;
use capsid_identity::PeerDigest;
use capsid_model::{
    NodeId,
    cluster::WorkerSession,
    time::{BootId, UnixMillis},
    versions,
};
use capsid_placement::node::{Capability, Ingress, NodeAddress};
use capsid_store::testing::reporting;

use crate::testing::{Cluster, tag};

struct Fixture {
    cluster: Cluster,

    proxy: NodeId,

    proxy_peer: PeerDigest,

    worker: NodeId,

    worker_peer: PeerDigest,

    epoch: NonZeroU64,

    session: WorkerSession,

    report: Heartbeat,
}

impl Fixture {
    fn create() -> Result<Self> {
        let cluster = Cluster::create()?;
        let proxy = cluster.proxy()?;
        let mut report = reporting(&[
            Capability::Management,
            Capability::RemoteCopy,
            Capability::Attachments,
            Capability::DirectAttachments,
            Capability::Execution,
        ]);
        report.boot_id = BootId::new();
        report.ingress = Some(Ingress::Direct {
            version: versions::CLUSTER_PROTOCOL,
            endpoint: "127.0.0.1:45556".parse()?,
        });
        let worker = cluster.connected_worker(report)?;
        Ok(Self {
            cluster,
            proxy: proxy.node,
            proxy_peer: proxy.peer,
            worker: worker.member.node,
            worker_peer: worker.member.peer,
            epoch: worker.epoch,
            session: worker.session,
            report: worker.heartbeat,
        })
    }

    fn poll(&self) -> Result<RelayPoll> {
        Ok(RelayPoll {
            version: versions::CLUSTER_PROTOCOL,
            agent: tag(1)?,
            sequence: NonZeroU64::MIN,
            last_controller_epoch: self.epoch.get(),
            workers: BTreeMap::from([(
                self.worker,
                self.report
                    .report
                    .ingress
                    .ok_or_else(|| Error::internal("endpoint"))?,
            )]),
            destination: NodeAddress::Tcp {
                endpoint: "127.0.0.1:45555".parse()?,
            },
        })
    }

    fn send(&self, poll: &RelayPoll) -> Result<RelayAssignment> {
        let mut registry = self.cluster.registry()?;
        Ok(registry.poll_relay(&self.proxy_peer, self.epoch, poll.clone(), Moment::now()?)?)
    }
}

#[test]
fn test_relay_assignment_fences_incarnations_sequences_addresses_and_controller_restarts() -> Result
{
    let mut f = Fixture::create()?;
    let mut poll = f.poll()?;
    assert_eq!(
        f.send(&poll)?.workers.get(&f.worker),
        Some(&f.report.report.ingress.ok_or("endpoint")?)
    );
    f.send(&poll)?;
    let mut registry = f.cluster.registry()?;
    let plan = registry
        .select_relay(f.worker, Moment::now()?)?
        .ok_or("no plan")?;
    assert_eq!(plan.proxy, f.proxy);
    assert_eq!(plan.agent, poll.agent);
    let destination = poll.destination;
    poll.destination = NodeAddress::Tcp {
        endpoint: "127.0.0.1:45557".parse()?,
    };
    assert!(f.send(&poll).is_err());
    poll.destination = destination;
    poll.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    assert!(f.send(&poll).is_err());
    poll.sequence = NonZeroU64::MIN;
    let old = poll.clone();
    poll.agent = tag(2)?;
    f.send(&poll)?;
    assert!(f.send(&old).is_err());
    assert!(check(&registry.connection, &plan, Moment::now()?).is_err());
    let plan = registry
        .select_relay(f.worker, Moment::now()?)?
        .ok_or("no plan")?;
    f.epoch = registry.next_controller_epoch()?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(check(&registry.connection, &plan, Moment::now()?).is_err());
    assert!(
        registry
            .poll_relay(&f.proxy_peer, plan.epoch, poll.clone(), Moment::now()?)
            .is_err()
    );
    // A retained exact request may reconnect to the newer controller, but its
    // cached worker report must reconnect before another ticket is issued.
    f.send(&poll)?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(
        registry
            .with_attachment_execution(
                &f.worker_peer,
                f.session,
                plan.epoch,
                Some(&plan),
                Moment::now()?,
                |_| Ok(())
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_proxy_and_worker_authorization_share_the_claim_transaction_and_expired_relay_leases_are_denied()
-> Result {
    let f = Fixture::create()?;
    let poll = f.poll()?;
    f.send(&poll)?;
    let mut registry = f.cluster.registry()?;
    let plan = registry
        .select_relay(f.worker, Moment::now()?)?
        .ok_or("no plan")?;
    assert!(
        registry
            .with_attachment_execution(
                &f.worker_peer,
                f.session,
                f.epoch,
                Some(&plan),
                Moment::now()?,
                |_| Ok(())
            )
            .is_ok()
    );
    assert!(
        registry
            .poll_relay(&f.worker_peer, f.epoch, poll.clone(), Moment::now()?)
            .is_err()
    );
    registry.connection.execute_unreplicated(
        "UPDATE proxy_relays SET record=json_set(record,'$.seen_ms',0)",
        [],
    )?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(check(&registry.connection, &plan, Moment::now()?).is_err());
    f.send(&poll)?;
    registry.revoke(f.proxy, UnixMillis::now())?;
    let mut called = false;
    assert!(
        registry
            .with_attachment_execution(
                &f.worker_peer,
                f.session,
                f.epoch,
                Some(&plan),
                Moment::now()?,
                |_| {
                    called = true;
                    Ok(())
                }
            )
            .is_err()
    );
    assert!(!called);
    Ok(())
}
