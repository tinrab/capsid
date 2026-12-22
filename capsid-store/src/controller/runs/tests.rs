use std::io;

use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, Launch, NamedCreation, OperationKind, PreparationId, PullPolicy, RequestId,
    RunSpec, Runtime, Standby,
    run::{self, RunSource, RunStage},
    time::UnixMillis,
};

use crate::{
    controller::{runs::MAX_PENDING_RUNS, *},
    testing::{self, new_instance, valid_name},
};

fn input(name: &str) -> RunSpec {
    RunSpec {
        name: valid_name(name),
        auto_remove: false,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        launch: Launch::new("registry.example/team/app:latest".to_owned()),
    }
}

fn source() -> RunSource {
    RunSource::Preparation {
        preparation: PreparationId::new(),
    }
}

fn spec(run: &RunSpec) -> InstanceSpec {
    InstanceSpec {
        datasets: Vec::new(),
        tags: Default::default(),
        image_mib: 0,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        buckets: Vec::new(),
        kms: Default::default(),
        ca: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: run.name.clone(),
        image: testing::image_id('a'),
        argv: vec!["/app".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: run.launch.resources.clone(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
    }
}

fn named(run: &RunSpec) -> Result<NamedCreation, io::Error> {
    Ok(NamedCreation {
        run: run.clone(),
        manifest: capsid_protocol::ContentDigest::read(b"source manifest".as_slice())?,
    })
}

#[test]
fn test_full_pending_queue_rejects_without_binding_id_and_cancellation_releases_capacity() -> Result
{
    let mut store = testing::store()?;
    let first = RequestId::new();
    store.begin_run(first, input("first"), source(), UnixMillis::now())?;
    for index in 1..MAX_PENDING_RUNS {
        store.begin_run(
            RequestId::new(),
            input(&format!("pending-{index}")),
            source(),
            UnixMillis::now(),
        )?;
    }
    let overflow = RequestId::new();
    assert!(matches!(
        store.begin_run(overflow, input("overflow"), source(), UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    assert!(store.get_run_intent(overflow)?.is_none());
    store.cancel_run(first, UnixMillis::now())?;
    store.begin_run(overflow, input("overflow"), source(), UnixMillis::now())?;
    assert_eq!(len_u64(store.list_pending_runs()?.len()), MAX_PENDING_RUNS);
    Ok(())
}

#[test]
fn test_pending_run_reserves_name_and_request_then_commits_creation_atomically() -> Result {
    let temporary = tempfile::tempdir()?;
    let path = StateRoot::new(temporary.path()).controller_db();
    let request = RequestId::new();
    let run = input("pending");
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let original = store.begin_run(request, run.clone(), source(), UnixMillis::now())?;
    assert_eq!(
        store.begin_run(request, run.clone(), source(), UnixMillis::now())?,
        original
    );
    assert!(
        store
            .begin_run(RequestId::new(), run.clone(), source(), UnixMillis::now())
            .is_err()
    );
    assert!(
        store
            .create_instance(new_instance(RequestId::new(), spec(&run)))
            .is_err()
    );
    assert!(
        store
            .create_instance(new_instance(request, spec(&input("different"))))
            .is_err()
    );
    let mut changed = run.clone();
    changed.launch.pull_policy = PullPolicy::Never;
    assert!(store.replay_create_run(request, &changed).is_err());
    assert!(
        store
            .begin_run(request, changed, source(), UnixMillis::now())
            .is_err()
    );
    let existing =
        store.create_instance(new_instance(RequestId::new(), spec(&input("existing"))))?;
    assert!(
        store
            .request_operation(
                existing.instance.id,
                request,
                OperationKind::Stop,
                UnixMillis::now()
            )
            .is_err()
    );
    drop(store);
    let mut reopened = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(reopened.list_pending_runs()?, vec![original]);
    let created = reopened.create_instance(new_instance(request, spec(&run)).run(named(&run)?))?;
    assert_eq!(reopened.list_pending_runs()?, []);
    assert_eq!(
        reopened
            .get_run_intent(request)?
            .ok_or("missing intent")?
            .state,
        run::State::Created {
            instance: created.instance.id
        }
    );
    assert_eq!(
        reopened
            .get_creation(request)?
            .ok_or("missing creation")?
            .instance
            .id,
        created.instance.id
    );
    assert_eq!(
        reopened
            .create_instance(new_instance(request, spec(&run)).run(named(&run)?))?
            .operation
            .id,
        created.operation.id
    );
    Ok(())
}

#[test]
fn test_cancellation_is_terminal_and_releases_only_the_waiting_name() -> Result {
    let mut store = testing::store()?;
    let request = RequestId::new();
    let run = input("cancelled");
    store.begin_run(request, run.clone(), source(), UnixMillis::now())?;
    let cancelled = store.cancel_run(request, UnixMillis::now())?;
    assert_eq!(cancelled.state, run::State::Cancelled);
    assert_eq!(store.cancel_run(request, UnixMillis::now())?, cancelled);
    assert!(
        store
            .create_instance(new_instance(request, spec(&run)).run(named(&run)?))
            .is_err()
    );
    assert_eq!(
        store.begin_run(request, run.clone(), source(), UnixMillis::now())?,
        cancelled
    );
    assert_eq!(
        store.advance_run(
            request,
            run::State::Pending {
                stage: RunStage::Preparing,
                blocked: None,
            },
            UnixMillis::now()
        )?,
        cancelled
    );
    store.begin_run(RequestId::new(), run, source(), UnixMillis::now())?;
    assert_eq!(store.list_pending_runs()?.len(), 1);
    assert_eq!(store.list_instances()?, []);
    Ok(())
}

#[test]
fn test_failed_run_retries_keep_failure_while_a_new_request_can_reuse_name() -> Result {
    let mut store = testing::store()?;
    let request = RequestId::new();
    let run = input("failed");
    store.begin_run(request, run.clone(), source(), UnixMillis::now())?;
    let failed = store.advance_run(
        request,
        run::State::Failed {
            reason: "source unavailable".to_owned(),
        },
        UnixMillis::now(),
    )?;
    assert_eq!(
        store.begin_run(request, run.clone(), source(), UnixMillis::now())?,
        failed
    );
    assert!(
        store
            .create_instance(new_instance(request, spec(&run)).run(named(&run)?))
            .is_err()
    );
    assert!(store.cancel_run(request, UnixMillis::now()).is_err());
    let next = RequestId::new();
    store.begin_run(next, run.clone(), source(), UnixMillis::now())?;
    let created = store.create_instance(new_instance(next, spec(&run)).run(named(&run)?))?;
    assert!(store.cancel_run(next, UnixMillis::now()).is_err());
    assert_eq!(
        store
            .replay_create_run(next, &run)?
            .ok_or("missing creation")?
            .instance
            .id,
        created.instance.id
    );
    Ok(())
}
