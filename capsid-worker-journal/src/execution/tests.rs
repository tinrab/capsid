use capsid_core::testing::Result;
use capsid_model::{
    CheckpointId, LeaseId, RequestId,
    checkpoint::Purpose,
    pool::{Arm, Lease, LeaseState},
};
use capsid_protocol::claim::Settings;

use crate::{execution::*, fixture::Fixture, testing::accept_execution};

fn record(state: State, export: Option<Export>) -> Checkpoint {
    Checkpoint {
        created_by: None,
        project: capsid_model::ProjectId::DEFAULT,
        last_error: None,
        id: CheckpointId::from_uuid(uuid::Uuid::nil()),
        name: None,
        instance: InstanceId::new(),
        holder: capsid_model::NodeId::new(),
        source_attempt: AttemptId::new(),
        create_request: RequestId::new(),
        state,
        manifest: None,
        restores: Vec::new(),
        export,
        copy: None,
        filled_by: None,
        purpose: Purpose::Kept,
        keep_running: false,
        volumes: Vec::new(),
        replica: None,
        shared: false,
    }
}

#[test]
fn test_a_failed_capture_holds_its_running_source_until_the_next_command() {
    let failed = |source_running| State::Failed {
        error: "no room".into(),
        source_running,
        busy: false,
    };
    assert!(holds_source(&record(State::Creating, None)));
    assert!(holds_source(&record(failed(true), None)));
    assert!(!holds_source(&record(failed(false), None)));
    assert!(!holds_source(&record(State::Captured, None)));
    assert!(!holds_source(&Checkpoint {
        purpose: Purpose::Save,
        ..record(State::Creating, None)
    }));
    // A command sent again before the controller heard of the failure keeps it.
    assert!(continues(
        &record(State::Creating, None),
        &record(failed(true), None)
    ));
}

#[test]
fn test_a_workers_checkpoint_copy_gives_way_to_a_record_that_asks_for_the_next_step() {
    let captured = record(State::Captured, None);
    assert!(continues(&record(State::Creating, None), &captured));
    assert!(!continues(
        &record(State::Ready, Some(Export::Requested)),
        &captured
    ));
    assert!(!continues(&record(State::Deleting, None), &captured));
    assert!(continues(
        &record(State::Deleting, None),
        &record(State::Deleted, None)
    ));
}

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

#[test]
fn test_a_worker_refuses_a_claim_for_a_member_that_is_not_ready() -> Result {
    let mut fixture = Fixture::create()?;
    let command = &mut fixture.delivery.command;
    command.arm = Some(arm(command.instance.attempt, 0));
    accept_execution(&mut fixture.journal, &fixture.delivery)?;
    let observations = fixture.journal.list_execution_observations()?;
    let lease = observations.first().and_then(|o| o.lease.as_ref());
    assert_eq!(lease.map(|lease| &lease.state), Some(&LeaseState::Refused));
    Ok(())
}

#[test]
fn test_a_lease_starts_once_the_sandbox_has_the_claims_settings() -> Result {
    let mut fixture = Fixture::create()?;
    let (id, attempt) = {
        let instance = &fixture.delivery.command.instance;
        (instance.id, instance.attempt)
    };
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
    let mut claim = arm(attempt, 0);
    claim
        .settings
        .environment
        .insert("TASK".into(), "crawl".into());
    let command = &mut fixture.delivery.command;
    command.arm = Some(claim.clone());
    command.sequence = command.sequence.saturating_add(1);
    accept_execution(&mut fixture.journal, &fixture.delivery)?;
    let arming = fixture.journal.list_arming()?;
    assert_eq!(arming.first().map(|(_, arm)| arm), Some(&claim));

    let state = |journal: &WorkerJournal| -> Result<LeaseState> {
        let observations = journal.list_execution_observations()?;
        let lease = observations.into_iter().find_map(|o| o.lease);
        Ok(lease.ok_or("no lease")?.state)
    };
    let now = capsid_host::boot_time()?;
    let waiting = Some("waiting for secrets".to_owned());
    fixture
        .journal
        .observe_arming(id, claim.lease, waiting.clone(), &now, UnixMillis::now())?;
    assert_eq!(state(&fixture.journal)?, LeaseState::Arming { waiting });
    let journal = &mut fixture.journal;
    journal.observe_arming(id, claim.lease, None, &now.after(900), UnixMillis::now())?;
    assert!(matches!(state(journal)?, LeaseState::Held { .. }));
    assert_eq!(journal.list_arming()?, [] as [(Instance, Arm); 0]);
    journal.expire_leases(&now.after(1500))?;
    assert!(!journal.lease_expired(id)?, "the wait used up the lease");
    Ok(())
}
