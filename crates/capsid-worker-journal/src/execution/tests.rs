use capsid_core::testing::Result;
use capsid_model::{
    LeaseId,
    pool::{Arm, Lease, LeaseState},
};
use capsid_protocol::claim::Settings;

use crate::{execution::*, fixture::Fixture, testing::accept_execution};

fn arm(attempt: AttemptId, renewal: u32) -> Arm {
    Arm {
        lease: LeaseId::new(),
        attempt,
        lease_ms: 1000,
        renewal,
        no_egress: false,
        settings: Settings::default(),
    }
}

#[test]
fn test_a_worker_keeps_the_first_claim_of_a_member_until_its_lease_ends() -> Result {
    let mut fixture = Fixture::create()?;
    let id = fixture.delivery.command.instance.id;
    let attempt = fixture.delivery.command.instance.attempt;
    accept_execution(&mut fixture.journal, &fixture.delivery)?;
    fixture.journal.observe_execution(
        id,
        attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    let send = |fixture: &mut Fixture, arm: &Arm| -> Result<Lease> {
        let command = &mut fixture.delivery.command;
        command.arm = Some(arm.clone());
        command.sequence = command.sequence.saturating_add(1);
        accept_execution(&mut fixture.journal, &fixture.delivery)?;
        // A repeated command changes nothing.
        accept_execution(&mut fixture.journal, &fixture.delivery)?;
        let observations = fixture.journal.list_execution_observations()?;
        let observation = observations.into_iter().next().ok_or("no report")?;
        Ok(observation.lease.ok_or("no lease")?)
    };

    let first = arm(attempt, 0);
    let held = send(&mut fixture, &first)?;
    assert_eq!(held.lease, first.lease);
    assert!(matches!(held.state, LeaseState::Held { .. }));
    assert_eq!(send(&mut fixture, &arm(attempt, 5))?, held);

    let longer = Arm {
        renewal: 1,
        lease_ms: 60_000,
        ..first.clone()
    };
    assert_eq!(send(&mut fixture, &longer)?.renewal, 1);
    let now = capsid_host::boot_time()?;
    fixture.journal.expire_leases(&now.after(30_000))?;
    assert!(!fixture.journal.lease_expired(id)?, "the renewal was lost");
    fixture.journal.expire_leases(&now.after(90_000))?;
    assert!(fixture.journal.lease_expired(id)?);
    let stopped = |fixture: &Fixture| -> Result<bool> {
        let instance = fixture.journal.find_execution_instance(id)?;
        Ok(instance.desired == DesiredState::Stopped)
    };
    assert!(stopped(&fixture)?);

    let late = Arm {
        renewal: 2,
        ..longer
    };
    assert_eq!(send(&mut fixture, &late)?.state, LeaseState::Expired);
    assert!(stopped(&fixture)?, "a late renewal started it again");
    Ok(())
}
