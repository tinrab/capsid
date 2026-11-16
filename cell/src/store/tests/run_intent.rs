use super::*;
use crate::{
    domain::{
        NamedCreation, PreparationId, PullPolicy, ResourceLimits, RunSource, RunStage, Runtime,
    },
    host::StateLayout,
};

fn input(name: &str) -> RunSpec {
    RunSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        template: None,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: Default::default(),
        children: None,
        readiness: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: name.to_owned(),
        image: "registry.example/team/app:latest".to_owned(),
        pull_policy: PullPolicy::Missing,
        argv: Vec::new(),
        entrypoint: None,
        environment: Default::default(),
        working_directory: None,
        user: None,
        stop_signal: None,
        resources: ResourceLimits::default(),
    }
}

fn source() -> RunSource {
    RunSource::Preparation {
        preparation: PreparationId::new(),
    }
}

fn spec(run: &RunSpec) -> InstanceSpec {
    InstanceSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: run.name.clone(),
        image: "a".repeat(64),
        argv: vec!["/app".to_owned()],
        env: Default::default(),
        process: Default::default(),
        resources: run.resources.clone(),
    }
}

fn named(run: &RunSpec) -> Result<NamedCreation, std::io::Error> {
    Ok(NamedCreation {
        run: run.clone(),
        manifest: cell_protocol::ContentDigest::read(b"source manifest".as_slice())?,
    })
}

#[test]
fn test_full_pending_queue_rejects_without_binding_id_and_cancellation_releases_capacity()
-> Result<(), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&temporary.path().controller_db())?;
    let first = RequestId::new();
    store.begin_run(first, input("first"), source())?;
    for index in 1..128 {
        store.begin_run(
            RequestId::new(),
            input(&format!("pending-{index}")),
            source(),
        )?;
    }
    let overflow = RequestId::new();
    assert!(matches!(
        store.begin_run(overflow, input("overflow"), source()),
        Err(StoreError::Busy(_))
    ));
    assert!(store.run_intent(overflow)?.is_none());
    store.cancel_run(first)?;
    store.begin_run(overflow, input("overflow"), source())?;
    assert_eq!(store.pending_runs()?.len(), 128);
    Ok(())
}

#[test]
fn test_pending_run_reserves_name_and_request_then_commits_creation_atomically()
-> Result<(), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().controller_db();
    let request = RequestId::new();
    let run = input("pending");
    let mut store = ControllerStore::open(&path)?;
    let original = store.begin_run(request, run.clone(), source())?;
    assert_eq!(store.begin_run(request, run.clone(), source())?, original);
    assert!(
        store
            .begin_run(RequestId::new(), run.clone(), source())
            .is_err()
    );
    assert!(store.create(RequestId::new(), spec(&run)).is_err());
    assert!(store.create(request, spec(&input("different"))).is_err());
    let mut changed = run.clone();
    changed.pull_policy = PullPolicy::Never;
    assert!(store.creation_for_run(request, &changed).is_err());
    assert!(store.begin_run(request, changed, source()).is_err());
    let existing = store.create(RequestId::new(), spec(&input("existing")))?;
    assert!(
        store
            .request(existing.instance.id, request, OperationKind::Stop)
            .is_err()
    );
    drop(store);
    let mut reopened = ControllerStore::open(&path)?;
    assert_eq!(reopened.pending_runs()?, vec![original]);
    let created = reopened.create_run(request, named(&run)?, spec(&run))?;
    assert!(reopened.pending_runs()?.is_empty());
    assert_eq!(
        reopened.run_intent(request)?.ok_or("missing intent")?.state,
        RunState::Created {
            instance: created.instance.id
        }
    );
    assert_eq!(
        reopened
            .creation(request)?
            .ok_or("missing creation")?
            .instance
            .id,
        created.instance.id
    );
    assert_eq!(
        reopened
            .create_run(request, named(&run)?, spec(&run))?
            .operation
            .id,
        created.operation.id
    );
    Ok(())
}

#[test]
fn test_cancellation_is_terminal_and_releases_only_the_waiting_name() -> Result<(), Box<dyn Error>>
{
    let temporary = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&temporary.path().controller_db())?;
    let request = RequestId::new();
    let run = input("cancelled");
    store.begin_run(request, run.clone(), source())?;
    let cancelled = store.cancel_run(request)?;
    assert_eq!(cancelled.state, RunState::Cancelled);
    assert_eq!(store.cancel_run(request)?, cancelled);
    assert!(store.create_run(request, named(&run)?, spec(&run)).is_err());
    assert_eq!(store.begin_run(request, run.clone(), source())?, cancelled);
    assert_eq!(
        store.advance_run(
            request,
            RunState::Pending {
                stage: RunStage::Preparing
            }
        )?,
        cancelled
    );
    store.begin_run(RequestId::new(), run, source())?;
    assert_eq!(store.pending_runs()?.len(), 1);
    assert!(store.list()?.is_empty());
    Ok(())
}

#[test]
fn test_failed_run_retries_keep_failure_while_a_new_request_can_reuse_name()
-> Result<(), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&temporary.path().controller_db())?;
    let request = RequestId::new();
    let run = input("failed");
    store.begin_run(request, run.clone(), source())?;
    let failed = store.advance_run(
        request,
        RunState::Failed {
            reason: "source unavailable".to_owned(),
        },
    )?;
    assert_eq!(store.begin_run(request, run.clone(), source())?, failed);
    assert!(store.create_run(request, named(&run)?, spec(&run)).is_err());
    assert!(store.cancel_run(request).is_err());
    let next = RequestId::new();
    store.begin_run(next, run.clone(), source())?;
    let created = store.create_run(next, named(&run)?, spec(&run))?;
    assert!(store.cancel_run(next).is_err());
    assert_eq!(
        store
            .creation_for_run(next, &run)?
            .ok_or("missing creation")?
            .instance
            .id,
        created.instance.id
    );
    Ok(())
}
