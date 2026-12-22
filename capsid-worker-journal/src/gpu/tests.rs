use capsid_core::testing::Result;
use capsid_model::{
    gpu::{Request, State},
    testing::gpu,
    worker::WorkerRecord,
};

use crate::{fixture::Fixture, gpu::*, testing::accept_execution};

fn wanting(runtime: Runtime, count: u8) -> Result<Fixture> {
    let mut fixture = Fixture::create()?;
    let spec = &mut fixture.delivery.command.instance.spec;
    spec.runtime = runtime;
    spec.resources.gpu = Some(Request {
        kinds: vec![Kind::create("h100-80gb")?, Kind::create("a100-80gb")?],
        count,
        memory_mib: 0,
    });
    accept_execution(&mut fixture.journal, &fixture.delivery)?;
    Ok(fixture)
}

fn ended(fixture: &mut Fixture) -> Result {
    let instance = &fixture.delivery.command.instance;
    fixture.journal.put_attempt(
        &WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: capsid_host::boot_id()?,
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        },
        UnixMillis::now(),
    )?;
    Ok(())
}

#[test]
fn test_gpus_of_one_kind_go_to_one_instance_until_it_ends() -> Result {
    let mut fixture = wanting(Runtime::Gvisor, 2)?;
    let instance = fixture.delivery.command.instance.clone();
    let gpus = [
        gpu("one", "h100-80gb"),
        gpu("two", "a100-80gb"),
        gpu("three", "a100-80gb"),
    ];
    let now = UnixMillis::now();
    let assigned = Assigning::Assigned(vec!["three".to_owned(), "two".to_owned()]);
    let journal = &mut fixture.journal;
    assert_eq!(journal.assign_gpus(&instance, &gpus, now)?, assigned);
    // A crash before the attempt was recorded changes nothing.
    journal.release_gpus()?;
    assert_eq!(journal.assign_gpus(&instance, &gpus, now)?, assigned);

    let mut other = instance.clone();
    other.id = InstanceId::new();
    assert_eq!(journal.assign_gpus(&other, &gpus, now)?, Assigning::Taken);
    ended(&mut fixture)?;
    fixture.journal.release_gpus()?;
    assert_eq!(fixture.journal.list_gpu_holdings()?.len(), 0);
    assert_eq!(fixture.journal.assign_gpus(&other, &gpus, now)?, assigned);
    // The controller does not know this one, so nothing can run for it.
    fixture.journal.release_gpus()?;
    assert_eq!(fixture.journal.list_gpu_holdings()?.len(), 0);
    Ok(())
}

#[test]
fn test_a_stopped_container_keeps_its_gpu_and_waits_if_it_fails() -> Result {
    let mut fixture = wanting(Runtime::Docker, 1)?;
    let instance = fixture.delivery.command.instance.clone();
    let mut gpus = [gpu("one", "h100-80gb"), gpu("two", "h100-80gb")];
    let now = UnixMillis::now();
    fixture.journal.assign_gpus(&instance, &gpus, now)?;
    ended(&mut fixture)?;
    fixture.journal.release_gpus()?;
    assert_eq!(fixture.journal.list_gpu_holdings()?.len(), 1);
    gpus[0].state = State::Unhealthy {
        reason: "Reset".to_owned(),
    };
    assert_eq!(
        fixture.journal.assign_gpus(&instance, &gpus, now)?,
        Assigning::Unusable {
            uuid: "one".to_owned()
        }
    );
    Ok(())
}
