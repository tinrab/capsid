use std::slice;

use capsid_core::testing::Result;
use capsid_model::{
    DesiredState, Instance, InstanceId, InstanceSpec, NamedCreation, NodeId, ObservedState,
    OperationKind, RequestId, SleepReason, Valid, checkpoint,
    durable::{self, Activity, ClassSpec, ClassState, Inspection, KeyAlarm, Settled, State},
    private_network::{Fencing, Seat},
    relocation::{self, MoveRequest, Relocation},
    run::RunSource,
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, guest::DURABLE_KEY_VARIABLE};

use crate::{
    ControllerStore, WorkerContact,
    controller::durables::{ClassSource, durable_routes},
    testing::{candidate, image_id, new_instance, node, store, valid_name, workers::Workers},
};

const IDLE_MS: u64 = 5000;

const PORT: u16 = 8080;

// When the sandbox of a test moves, long before it counts as idle.
const MOVING_MS: u64 = 15;

struct Fixture {
    store: ControllerStore,
}

impl Fixture {
    fn create() -> Result<Self> {
        Self::with(serde_json::json!({}))
    }

    fn with(extra: serde_json::Value) -> Result<Self> {
        let mut fixture = Self { store: store()? };
        fixture.store.create_durable_class(
            RequestId::new(),
            Valid::create(Self::spec(extra)?)?,
            Some(Self::source()?),
            UnixMillis::from_ms(0),
        )?;
        Ok(fixture)
    }

    fn spec(extra: serde_json::Value) -> Result<ClassSpec> {
        let mut definition = serde_json::json!({
            "name":"chat","image":"python","port":PORT,"idle_ms":IDLE_MS,
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        });
        if let (Some(definition), Some(extra)) = (definition.as_object_mut(), extra.as_object()) {
            definition.extend(extra.clone());
        }
        Ok(serde_json::from_value(definition)?)
    }

    fn source() -> Result<ClassSource> {
        let mut sandbox: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"chat","image":image_id('a'),"argv":["/bin/sh"],"environment":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        sandbox.name = valid_name("chat");
        sandbox.exposed_ports = vec![PORT.try_into()?];
        Ok(ClassSource {
            manifest: ContentDigest::of(b"pinned image manifest"),
            sandbox,
        })
    }

    fn activate(&mut self, key: &str, now: u64) -> Result<Inspection> {
        Ok(self.store.activate_durable(
            "chat",
            key,
            UnixMillis::from_ms(now),
            &[candidate(node())],
        )?)
    }

    fn advance(&mut self, now: u64) -> Result<Inspection> {
        self.store
            .advance_durables(UnixMillis::from_ms(now), &[candidate(node())], &[])?;
        Ok(self.store.inspect_durable("chat", "room-1")?)
    }

    // Boots the sandbox's instance and reports it ready.
    fn launch(&mut self, inspection: &Inspection) -> Result<Instance> {
        let instance = self.boot(inspection)?;
        self.ready(&instance)?;
        Ok(self.store.find_instance(instance.id)?)
    }

    // Plays the job controller: turns the sandbox's pending run into an
    // instance that is not ready yet.
    fn boot(&mut self, inspection: &Inspection) -> Result<Instance> {
        let durable = &inspection.durable;
        let request = RequestId::derived(
            durable.request_id,
            &format!("run/{}", durable.generation + 1),
        );
        let intent = self
            .store
            .get_run_intent(request)?
            .ok_or("missing durable run")?;
        let RunSource::Resolved { manifest, spec } = intent.source else {
            return Err("wrong durable run source".into());
        };
        Ok(self
            .store
            .create_instance(new_instance(request, *spec).run(NamedCreation {
                run: intent.run,
                manifest,
            }))?
            .instance)
    }

    fn ready(&mut self, instance: &Instance) -> Result {
        self.store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
            },
            UnixMillis::now(),
        )?;
        Ok(())
    }
}

fn other_node() -> NodeId {
    NodeId::from_uuid(uuid::Uuid::from_u128(2))
}

fn silent(node: NodeId) -> WorkerContact {
    WorkerContact {
        node,
        online: false,
        silent_ms: 3_600_000,
        labels: Default::default(),
        ingress: true,
    }
}

fn online(node: NodeId) -> WorkerContact {
    WorkerContact {
        node,
        online: true,
        silent_ms: 0,
        labels: Default::default(),
        ingress: true,
    }
}

#[test]
fn test_a_sandbox_starts_on_activation_and_stops_when_idle() -> Result {
    let mut fixture = Fixture::create()?;
    let first = fixture.activate("room-1", 0)?;
    assert_eq!(first.durable.state, State::Starting);
    assert_eq!(first.durable.active_until, UnixMillis::from_ms(IDLE_MS));
    assert!(!first.ready());
    let instance = fixture.launch(&first)?;
    assert!(instance.spec.exposed_ports.contains(&PORT.try_into()?));
    assert!(instance.spec.name.as_str().starts_with("chat-"));

    let running = fixture.advance(10)?;
    assert_eq!(running.durable.state, State::Running);
    assert_eq!(running.durable.instance, Some(instance.id));
    assert_eq!(running.durable.generation, 1);
    assert!(running.ready());

    // A request inside the idle time moves it later.
    fixture.activate("room-1", 1000)?;
    assert_eq!(fixture.advance(IDLE_MS + 10)?.durable.state, State::Running);

    let stopping = fixture.advance(IDLE_MS + 2000)?;
    assert_eq!(stopping.durable.state, State::Stopping);
    let stopped_instance = fixture.store.find_instance(instance.id)?;
    assert_eq!(stopped_instance.desired, DesiredState::Stopped);
    fixture.store.end_attempt(
        &stopped_instance,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert_eq!(
        fixture.advance(IDLE_MS + 2010)?.durable.state,
        State::Stopped
    );

    // The next request starts the same instance again.
    let woken = fixture.activate("room-1", 20_000)?;
    assert_eq!(woken.durable.state, State::Starting);
    assert_eq!(woken.durable.cycle, 1);
    let restarted = fixture.store.find_instance(instance.id)?;
    assert_eq!(restarted.desired, DesiredState::Running);
    fixture.ready(&restarted)?;
    let running = fixture.advance(20_010)?;
    assert_eq!(running.durable.state, State::Running);
    assert_eq!(running.durable.generation, 1);

    // An operator's stop leaves it stopped until the next request.
    let operator = fixture.store.find_instance(instance.id)?;
    fixture.store.request_operation(
        operator.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert_eq!(fixture.advance(20_020)?.durable.state, State::Stopped);
    Ok(())
}

#[test]
fn test_each_key_gets_its_own_sandbox_and_instance_name() -> Result {
    let mut fixture = Fixture::create()?;
    let first = fixture.activate("room-1", 0)?;
    let again = fixture.activate("room-1", 10)?;
    let second = fixture.activate("room-2", 10)?;
    assert_eq!(first.durable.id, again.durable.id);
    assert_ne!(first.durable.id, second.durable.id);
    assert_ne!(first.durable.instance_name, second.durable.instance_name);
    assert_eq!(fixture.store.list_durables("chat")?.len(), 2);
    assert!(fixture.activate("bad/key", 0).is_err());

    // An instance of the project's own already holds the name of room-3.
    let mut spec = Fixture::source()?.sandbox;
    spec.name = durable::instance_name(&valid_name("chat"), "room-3")?;
    fixture
        .store
        .create_instance(new_instance(RequestId::new(), spec))?;
    let refused = fixture
        .activate("room-3", 10)
        .err()
        .ok_or("room-3 activated")?;
    assert!(refused.to_string().contains("already taken"), "{refused}");
    Ok(())
}

#[test]
fn test_a_class_replays_its_request_and_keeps_its_volume_and_node() -> Result {
    let mut fixture = Fixture::create()?;
    let request = RequestId::new();
    let spec = Fixture::spec(serde_json::json!({"name":"notes"}))?;
    let created = fixture.store.create_durable_class(
        request,
        Valid::create(spec.clone())?,
        Some(Fixture::source()?),
        UnixMillis::from_ms(0),
    )?;
    let replayed = fixture.store.create_durable_class(
        request,
        Valid::create(spec.clone())?,
        Some(Fixture::source()?),
        UnixMillis::from_ms(0),
    )?;
    assert_eq!(created.id, replayed.id);
    let other = Fixture::spec(serde_json::json!({"name":"notes","idle_ms":9000}))?;
    assert!(
        fixture
            .store
            .create_durable_class(
                request,
                Valid::create(other.clone())?,
                Some(Fixture::source()?),
                UnixMillis::from_ms(0)
            )
            .is_err()
    );
    assert!(
        fixture
            .store
            .create_durable_class(
                RequestId::new(),
                Valid::create(spec)?,
                Some(Fixture::source()?),
                UnixMillis::from_ms(0)
            )
            .is_err()
    );

    // A new idle time applies to the running sandboxes as they are.
    let updated = fixture.store.update_durable_class(
        "notes",
        RequestId::new(),
        Valid::create(other)?,
        Some(Fixture::source()?),
        UnixMillis::from_ms(1),
    )?;
    assert_eq!(updated.revision, 1);
    assert_eq!(updated.spec.idle_ms(), 9000);
    let resized = Fixture::spec(serde_json::json!({
        "name":"notes","idle_ms":9000,"resources":{"vcpus":1,"memory_mib":256,"writable_mib":32}
    }))?;
    let updated = fixture.store.update_durable_class(
        "notes",
        RequestId::new(),
        Valid::create(resized)?,
        Some(Fixture::source()?),
        UnixMillis::from_ms(1),
    )?;
    assert_eq!(updated.revision, 2);
    let volume = Fixture::spec(serde_json::json!({
        "name":"notes","volume":{"size_mib":64,"path":"/data"}
    }))?;
    assert!(
        fixture
            .store
            .update_durable_class(
                "notes",
                RequestId::new(),
                Valid::create(volume)?,
                Some(Fixture::source()?),
                UnixMillis::from_ms(1)
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_class_is_removed_only_without_sandboxes() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.activate("room-1", 0)?;
    assert!(fixture.store.remove_durable_class("chat").is_err());

    // A sandbox whose run is still pending goes once the run is cancelled,
    // and gives up its key.
    fixture
        .store
        .remove_durable("chat", "room-1", UnixMillis::from_ms(1))?;
    assert_eq!(fixture.advance(10)?.durable.state, State::Removing);
    fixture
        .store
        .advance_durables(UnixMillis::from_ms(20), &[candidate(node())], &[])?;
    assert!(fixture.store.inspect_durable("chat", "room-1").is_err());
    assert_eq!(fixture.store.list_durables("chat")?, []);

    let class = fixture.store.remove_durable_class("chat")?;
    assert_eq!(class.state, ClassState::Removed);
    assert!(fixture.store.list_durable_classes()?.is_empty());
    Ok(())
}

#[test]
fn test_an_idle_checkpoint_resumes_the_sandbox_once_and_is_then_discarded() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"idle": "checkpoint"}))?;
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.launch(&first)?;
    assert_eq!(fixture.advance(10)?.durable.state, State::Running);

    let stopping = fixture.advance(IDLE_MS + 10)?;
    assert_eq!(stopping.durable.state, State::Stopping);
    let id = stopping.durable.checkpoint.ok_or_else(|| {
        format!(
            "an idle sandbox is checkpointed: {:?}",
            stopping.durable.checkpoint_error
        )
    })?;
    let mut record = fixture.store.find_checkpoint(id)?;
    assert!(record.purpose.in_place());
    assert_eq!(record.source_attempt, instance.attempt);
    assert_eq!(
        fixture.store.find_instance(instance.id)?.desired,
        DesiredState::Stopped
    );

    // Plays the worker: the capture finishes and the instance stops.
    record.state = checkpoint::State::Captured;
    fixture
        .store
        .observe_checkpoint(&record, UnixMillis::from_ms(1))?;
    fixture.store.end_attempt(
        &instance,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    record.state = checkpoint::State::Ready;
    fixture
        .store
        .observe_checkpoint(&record, UnixMillis::from_ms(1))?;
    let stopped = fixture.advance(IDLE_MS + 20)?;
    assert_eq!(stopped.durable.state, State::Stopped);
    assert_eq!(stopped.durable.checkpoint, Some(id));

    // The next request restores the same instance from the checkpoint.
    let woken = fixture.activate("room-1", 20_000)?;
    assert_eq!(woken.durable.state, State::Starting);
    let restoring = fixture.store.find_checkpoint(id)?;
    let checkpoint::State::Restoring { attempt, .. } = restoring.state else {
        return Err("the next request restores the checkpoint".into());
    };
    let restored = fixture.store.find_instance(instance.id)?;
    assert_eq!(restored.attempt, attempt);
    assert_eq!(restored.desired, DesiredState::Running);
    fixture.ready(&restored)?;
    let mut record = fixture.store.find_checkpoint(id)?;
    record.state = checkpoint::State::Ready;
    fixture
        .store
        .observe_checkpoint(&record, UnixMillis::from_ms(1))?;

    // A used checkpoint is discarded while the sandbox runs on.
    let running = fixture.advance(20_010)?;
    assert_eq!(running.durable.state, State::Running);
    let mut record = fixture.store.find_checkpoint(id)?;
    assert_eq!(record.state, checkpoint::State::Deleting);
    record.state = checkpoint::State::Deleted;
    fixture
        .store
        .observe_checkpoint(&record, UnixMillis::from_ms(1))?;
    let settled = fixture.advance(20_020)?;
    assert_eq!(settled.durable.checkpoint, None);
    assert_eq!(settled.durable.checkpoint_error, None);
    Ok(())
}

// Copies the sandbox's checkpoint to another worker and hands it over, as a
// drain does.
fn moved(
    fixture: &mut Fixture,
    workers: &mut Workers,
    id: InstanceId,
    wake: bool,
) -> Result<NodeId> {
    let (from, to) = (fixture.store.find_instance(id)?.worker, NodeId::new());
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(to),
        force: false,
    };
    let record = fixture
        .store
        .move_instance(id, &request, UnixMillis::now())?;
    if wake {
        fixture.store.sleep_instance(
            id,
            RequestId::new(),
            SleepReason::Moving,
            UnixMillis::from_ms(0),
        )?;
        workers.run(&mut fixture.store, from)?;
    }
    let instance = fixture.store.find_instance(id)?;
    let checkpoint = fixture
        .store
        .get_resumable_checkpoint(&instance)?
        .ok_or("nothing to resume from")?;
    let next = Relocation {
        node: Some(to),
        checkpoint: Some(checkpoint.id),
        wake,
        state: relocation::State::Copying,
        ..record.clone()
    };
    assert!(fixture.store.advance_relocation(&record, &next)?);
    let next = fixture
        .store
        .copy_for_relocation(&next, UnixMillis::now())?;
    Workers::run_copies(&mut fixture.store, to)?;
    // Nothing happens to the durable on the way.
    let before = fixture.store.inspect_durable("chat", "room-1")?.durable;
    assert_eq!(fixture.advance(MOVING_MS)?.durable.state, before.state);
    let next = fixture
        .store
        .hand_over_relocation(&next, &[candidate(to)], UnixMillis::now())?;
    if wake {
        workers.run(&mut fixture.store, to)?;
        assert!(
            fixture
                .store
                .land_relocation(&next, UnixMillis::now())?
                .is_some()
        );
    }
    Ok(to)
}

#[test]
fn test_a_sandbox_that_moves_running_or_idle_keeps_its_generation() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"idle": "checkpoint"}))?;
    let mut workers = Workers::default();
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.boot(&first)?;
    workers.run(&mut fixture.store, instance.worker)?;
    let running = fixture.advance(10)?.durable;
    assert_eq!(running.state, State::Running);

    let to = moved(&mut fixture, &mut workers, instance.id, true)?;
    let after = fixture.advance(20)?.durable;
    assert_eq!(after.state, State::Running);
    assert_eq!(after.generation, running.generation);
    assert_eq!(after.instance, Some(instance.id));

    let stopping = fixture.advance(IDLE_MS + 30)?.durable;
    assert_eq!(stopping.state, State::Stopping);
    workers.run(&mut fixture.store, to)?;
    let idle = fixture.advance(IDLE_MS + 40)?.durable;
    assert_eq!(idle.state, State::Stopped);
    let last = moved(&mut fixture, &mut workers, instance.id, false)?;
    let resting = fixture.advance(IDLE_MS + 50)?.durable;
    assert_eq!(resting.state, State::Stopped);
    assert_eq!(resting.checkpoint, idle.checkpoint);

    let woken = fixture.activate("room-1", 20_000)?.durable;
    assert_eq!(woken.state, State::Starting);
    workers.run(&mut fixture.store, last)?;
    let woken = fixture.advance(20_010)?.durable;
    assert_eq!(woken.state, State::Running);
    assert_eq!(woken.generation, running.generation);
    let told = &workers.told[&(last, instance.id)];
    assert_eq!(
        told.restore.as_ref().map(|restore| restore.checkpoint),
        idle.checkpoint
    );
    Ok(())
}

#[test]
fn test_a_slow_start_counts_the_idle_time_from_readiness() -> Result {
    let mut fixture = Fixture::create()?;
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.boot(&first)?;

    // Booting past the idle time does not stop it under the waiting request.
    assert_eq!(
        fixture.advance(IDLE_MS + 10)?.durable.state,
        State::Starting
    );
    fixture.ready(&instance)?;
    let running = fixture.advance(IDLE_MS + 20)?;
    assert_eq!(running.durable.state, State::Running);
    assert_eq!(
        running.durable.active_until,
        UnixMillis::from_ms(2 * IDLE_MS + 20)
    );
    Ok(())
}

#[test]
fn test_a_start_that_outlasts_every_waiting_request_is_stopped() -> Result {
    let mut fixture = Fixture::create()?;
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.boot(&first)?;
    let abandoned = fixture.advance(IDLE_MS + 60_000)?;
    assert_eq!(abandoned.durable.state, State::Stopping);
    assert_eq!(
        fixture.store.find_instance(instance.id)?.desired,
        DesiredState::Stopped
    );
    Ok(())
}

#[test]
fn test_a_sandbox_with_storage_starts_elsewhere_when_its_worker_is_gone() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"storage_mib": 8, "shards": 4}))?;
    assert_eq!(fixture.store.list_durable_shards("chat")?.len(), 4);
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.launch(&first)?;
    assert_eq!(
        instance.spec.environment.get(DURABLE_KEY_VARIABLE),
        Some(&"room-1".to_owned())
    );
    assert_eq!(fixture.advance(10)?.durable.generation, 1);

    // The worker's routes seat the key's sandbox, in the key's shard.
    let (_, _, seats) = durable_routes(&fixture.store.connection, node())?;
    assert_eq!(seats.len(), 1);
    assert_eq!(seats[0].instance, instance.id);
    assert_eq!(seats[0].shard, Some(durable::shard_of("room-1", 4)));

    // A worker out of contact for less than its lease keeps the sandbox.
    let briefly = WorkerContact {
        silent_ms: 1000,
        ..silent(node())
    };
    fixture.store.advance_durables(
        UnixMillis::from_ms(20),
        &[candidate(other_node())],
        &[briefly],
    )?;
    assert_eq!(
        fixture
            .store
            .inspect_durable("chat", "room-1")?
            .durable
            .instance,
        Some(instance.id)
    );

    fixture.store.advance_durables(
        UnixMillis::from_ms(30),
        &[candidate(other_node())],
        &[silent(node())],
    )?;
    let old = fixture.store.find_instance(instance.id)?;
    assert!(
        old.replaced_by.is_some(),
        "{:?}",
        fixture
            .store
            .inspect_durable("chat", "room-1")?
            .durable
            .blocked
    );
    let moved = fixture.advance(40)?;
    let current = moved.instance.as_ref().ok_or("no new instance")?;
    assert_ne!(current.id, instance.id);
    assert_eq!(current.worker, other_node());
    assert_eq!(moved.durable.generation, 2);
    assert_eq!(moved.durable.state, State::Starting);
    let (_, _, seats) = durable_routes(&fixture.store.connection, node())?;
    assert_eq!(seats, [] as [Seat; 0]);

    // The old instance stops when its worker is back, and is then removed.
    assert_eq!(old.desired, DesiredState::Stopped);
    assert_eq!(moved.durable.abandoned, vec![instance.id]);
    fixture.store.observe_instance(
        old.id,
        old.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    fixture.advance(50)?;
    assert_eq!(
        fixture.store.find_instance(old.id)?.desired,
        DesiredState::Absent
    );
    fixture.store.observe_instance(
        old.id,
        old.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    assert_eq!(
        fixture.advance(60)?.durable.abandoned,
        [] as [InstanceId; 0]
    );
    Ok(())
}

#[test]
fn test_an_idle_sandbox_on_a_gone_worker_waits_for_its_next_request() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"storage_mib": 8}))?;
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.launch(&first)?;
    fixture.advance(10)?;
    fixture.store.advance_durables(
        UnixMillis::from_ms(IDLE_MS + 10),
        &[candidate(other_node())],
        &[silent(node())],
    )?;
    let stopped = fixture.store.inspect_durable("chat", "room-1")?;
    assert_eq!(stopped.durable.state, State::Stopped);
    assert!(
        fixture
            .store
            .find_instance(instance.id)?
            .replaced_by
            .is_none()
    );
    Ok(())
}

#[test]
fn test_reports_keep_a_sandbox_up_and_its_alarm_wakes_it() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"storage_mib": 8}))?;
    let first = fixture.activate("room-1", 0)?;
    let instance = fixture.launch(&first)?;
    let running = fixture.advance(10)?;
    let class = running.durable.class;
    let seen = Activity {
        class,
        key: "room-1".to_owned(),
        generation: 1,
        requests: 3,
        open: false,
    };
    fixture.store.report_durable_activity(
        node(),
        slice::from_ref(&seen),
        &[],
        UnixMillis::from_ms(4000),
    )?;
    assert_eq!(
        fixture
            .store
            .inspect_durable("chat", "room-1")?
            .durable
            .active_until,
        UnixMillis::from_ms(4000 + IDLE_MS)
    );

    // A report from another worker, or about an older generation, is
    // ignored.
    fixture.store.report_durable_activity(
        other_node(),
        slice::from_ref(&seen),
        &[],
        UnixMillis::from_ms(8000),
    )?;
    let stale = Activity {
        generation: 0,
        ..seen.clone()
    };
    fixture
        .store
        .report_durable_activity(node(), &[stale], &[], UnixMillis::from_ms(8000))?;
    assert_eq!(
        fixture
            .store
            .inspect_durable("chat", "room-1")?
            .durable
            .active_until,
        UnixMillis::from_ms(4000 + IDLE_MS)
    );

    let alarm = KeyAlarm {
        class,
        key: "room-1".to_owned(),
        generation: 1,
        due_at: Some(UnixMillis::from_ms(30_000)),
    };
    fixture
        .store
        .report_durable_activity(node(), &[], &[alarm], UnixMillis::from_ms(8000))?;
    assert_eq!(
        fixture
            .store
            .inspect_durable("chat", "room-1")?
            .durable
            .alarm_at,
        Some(UnixMillis::from_ms(30_000))
    );

    // It stops when idle, and starts again when its alarm is due.
    fixture.advance(4000 + IDLE_MS + 10)?;
    let stopping = fixture.store.find_instance(instance.id)?;
    fixture.store.end_attempt(
        &stopping,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert_eq!(fixture.advance(20_000)?.durable.state, State::Stopped);
    let woken = fixture.advance(30_000)?;
    assert_eq!(woken.durable.state, State::Starting);
    assert_eq!(woken.durable.alarm_at, None);
    Ok(())
}

#[test]
fn test_a_key_made_again_starts_past_the_generations_of_the_removed_one() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"storage_mib": 8}))?;
    let first = fixture.activate("room-1", 0)?;
    fixture.launch(&first)?;
    assert_eq!(fixture.advance(10)?.durable.since, 1);
    fixture
        .store
        .remove_durable("chat", "room-1", UnixMillis::from_ms(1))?;
    for now in [20, 30, 40, 50] {
        fixture
            .store
            .advance_durables(UnixMillis::from_ms(now), &[candidate(node())], &[])?;
        let Ok(inspection) = fixture.store.inspect_durable("chat", "room-1") else {
            break;
        };
        // Plays the worker: the instance stops, then goes.
        if let Some(instance) = inspection.instance {
            let state = match instance.desired {
                DesiredState::Absent => ObservedState::Removed,
                _ => ObservedState::Stopped { outcome: None },
            };
            fixture.store.observe_instance(
                instance.id,
                instance.attempt,
                state,
                UnixMillis::now(),
            )?;
        }
    }
    assert_eq!(fixture.store.list_durables("chat")?, []);

    let again = fixture.activate("room-1", 100)?;
    assert_eq!(again.durable.generation, 1);
    assert_eq!(again.durable.since, 2);
    fixture.launch(&again)?;
    let running = fixture.advance(110)?;
    assert_eq!(running.durable.generation, 2);
    Ok(())
}

#[test]
fn test_the_shards_of_a_class_with_storage_get_replicas_and_no_owner() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"storage_mib": 8, "shards": 2}))?;
    let [a, b, c, d] = [1, 2, 3, 4].map(|id| NodeId::from_uuid(uuid::Uuid::from_u128(id)));
    let store = &mut fixture.store;
    store.assign_durable_shards(UnixMillis::from_ms(10), &[a, b, c].map(online))?;
    for shard in store.list_durable_shards("chat")? {
        assert_eq!(shard.owner, None);
        assert_eq!(shard.replicas, vec![a, b, c]);
        assert_eq!(shard.generation, 1);
    }
    let routes = store.private_routes(b)?;
    assert_eq!(routes.durables.len(), 2);
    assert!(
        routes
            .durables
            .iter()
            .all(|route| route.fencing == Fencing::Key && route.keeper() == Some(a))
    );

    // The first replica's worker is gone: the second keeps the shard, and
    // copies it to a new worker from the replicas before.
    let contacts = [silent(a), online(b), online(c), online(d)];
    store.assign_durable_shards(UnixMillis::from_ms(20), &contacts)?;
    let shards = store.list_durable_shards("chat")?;
    for shard in &shards {
        assert_eq!(shard.replicas, vec![b, c, d]);
        assert_eq!(shard.previous, vec![a, b, c]);
        assert_eq!(shard.generation, 2);
    }
    let settled: Vec<Settled> = shards
        .iter()
        .map(|shard| Settled {
            class: shard.class,
            shard: shard.index,
            generation: shard.generation,
        })
        .collect();
    store.settle_durable_shards(c, &settled)?;
    assert_eq!(store.list_durable_shards("chat")?, shards);
    store.settle_durable_shards(b, &settled)?;
    assert!(
        store
            .list_durable_shards("chat")?
            .iter()
            .all(|shard| shard.previous.is_empty())
    );
    Ok(())
}
