use std::num::NonZeroU64;

use capsid_cluster_registry::Moment;
use capsid_core::{Category, testing::Result};
use capsid_egress::lease::{Ask, Owner, Question};
use capsid_error as error;
use capsid_identity::PeerDigest;
use capsid_model::{Instance, InstanceSpec, RequestId, cluster::WorkerSession};
use capsid_store::testing::{new_instance, reporting, spec};

use super::*;
use crate::testing::{Cluster, ConnectedWorker};

struct Fixture {
    cluster: Cluster,

    epoch: NonZeroU64,

    store: ControllerStore,

    instance: Instance,
}

impl Fixture {
    fn ask(&mut self, peer: &PeerDigest, session: WorkerSession) -> error::Result<Answer> {
        let mut registry = self.cluster.registry()?;
        let worker = Worker {
            root: &StateRoot::new(self.cluster.path()),
            registry: &mut registry,
            store: &mut self.store,
            peer,
            epoch: self.epoch,
            now: Moment::now()?,
        };
        let owner = Owner {
            instance: self.instance.id,
            attempt: self.instance.attempt,
        };
        let ask = Ask::Lease {
            known: None,
            seen: None,
        };
        let request = AuthorityRequest {
            version: versions::CLUSTER_PROTOCOL,
            session,
            question: Question { owner, ask },
        };
        execute(worker, request, &Keyring::default())
    }
}

#[test]
fn test_only_the_worker_of_an_attempt_learns_what_it_may_reach() -> Result {
    let cluster = Cluster::create()?;
    let mut report = reporting(&[Capability::Execution, Capability::RestrictedEgress]);
    report.boot_id = capsid_host::boot_id()?;
    let own = cluster.connected_worker(report.clone())?;
    let ConnectedWorker {
        member: other,
        session,
        ..
    } = cluster.connect_worker(own.epoch, report)?;
    let mut store = cluster.store()?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Closed,
        ..spec("agent")
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec).on(own.member.node))?
        .instance;
    let mut fixture = Fixture {
        cluster,
        epoch: own.epoch,
        store,
        instance,
    };

    let answer = fixture.ask(&own.member.peer, own.session)?;
    assert!(matches!(answer, Answer::Lease { terms: Some(_), .. }));
    assert!(matches!(fixture.ask(&other.peer, session)?, Answer::Ended));
    let stolen = fixture.ask(&other.peer, own.session).err();
    assert_eq!(
        stolen.map(|error| error.category()),
        Some(Category::PermissionDenied)
    );
    Ok(())
}
