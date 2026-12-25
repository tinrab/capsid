use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use capsid_attachment::{Broker, Operation, Target, direct::*};
use capsid_cluster_protocol::relay::Plan;
use capsid_core::testing::Result;
use capsid_error as error;
use capsid_model::{AttemptId, InstanceId, NodeId, cluster::WorkerSession, time::UnixMillis};
use capsid_placement::node::{Capability, NodeAddress};
use capsid_store::testing::reporting;
use tokio::time;
use uuid::Uuid;

use crate::testing::{Cluster, tag};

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
            self.cluster.identity.info.clone(),
            &self.cluster.authority.signatory(),
            self.plan.clone(),
            Target {
                project: capsid_model::ProjectId::DEFAULT,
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
        Ok(DirectRequest {
            session: WorkerSession {
                cluster: self.cluster.identity.info.id,
                node: self.plan.worker,
                agent: tag(1)?,
                controller_epoch: self.plan.epoch,
            },
            ticket: value.open()?.ticket.id,
            action: Action::Claim,
        })
    }
}

struct Scope(Arc<AtomicBool>);

impl Drop for Scope {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn test_a_delegation_names_its_ticket_and_only_its_own_cluster_takes_it() -> Result {
    let fixture = Fixture::create()?;
    let broker = Arc::new(Broker::default());
    let value = fixture.delegate(&broker, Box::new(()))?;
    let attachment = value.open()?;
    assert_eq!(attachment.proxy, fixture.plan.proxy);
    assert_eq!(attachment.ticket.target.node(), fixture.plan.worker);
    assert!(
        broker
            .direct_target(&fixture.request(&value)?)
            .is_ok_and(|(target, ..)| target.node() == fixture.plan.worker)
    );

    let at = |time| {
        value
            .voucher
            .open::<DirectAttachment>(&value.cluster, None, time)
    };
    at(UnixMillis::now())?;
    assert!(at(UnixMillis::now() + Duration::from_mins(1)).is_err());

    let bytes = serde_json::to_vec(&value)?;
    let mut elsewhere: Delegation = serde_json::from_slice(&bytes)?;
    elsewhere.cluster = Cluster::create()?.identity.info;
    assert!(elsewhere.open().is_err());
    let mut later: Delegation = serde_json::from_slice(&bytes)?;
    later.version += 1;
    assert!(later.open().is_err());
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
    let usage = serde_json::to_value(broker.usage())?;
    assert_eq!(usage["delegated_streams"], 1);
    assert_eq!(usage["controller_streams"], 0);
    let cancel = broker
        .ticket_cancel(request.ticket)
        .ok_or("missing ticket")?;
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
        .ticket_deadline(request.ticket)
        .ok_or("missing draining ticket")?;
    broker.direct_apply(&request, true)?;
    assert_eq!(
        broker
            .ticket_deadline(request.ticket)
            .ok_or("missing draining ticket")?,
        deadline
    );
    request.action = Action::Check;
    assert!(broker.direct_apply(&request, true).is_err());
    request.action = Action::Claim;
    assert!(broker.direct_apply(&request, true).is_err());
    time::timeout(Duration::from_secs(4), cancel.cancelled()).await?;
    assert!(released.load(Ordering::Acquire));
    assert!(broker.direct_apply(&request, true).is_err());
    broker.shutdown().await;
    Ok(())
}
