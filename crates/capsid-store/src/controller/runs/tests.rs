use std::io;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, Launch, NamedCreation, OperationKind, PreparationId, PullPolicy, RequestId,
    RunSpec,
    run::{self, RunSource},
    standby::Standby,
    time::UnixMillis,
};

use crate::{
    controller::*,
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
        name: run.name.clone(),
        argv: vec!["/app".to_owned()],
        resources: run.launch.resources.clone(),
        ..testing::small_spec("run")
    }
}

fn named(run: &RunSpec) -> Result<NamedCreation, io::Error> {
    Ok(NamedCreation {
        run: run.clone(),
        manifest: capsid_protocol::ContentDigest::read(b"source manifest".as_slice())?,
    })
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
    changed.launch.pull_policy = Some(PullPolicy::Never);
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
