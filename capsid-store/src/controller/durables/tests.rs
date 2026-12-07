use capsid_model::{
    DesiredState, Instance, NamedCreation, ObservedState, OperationKind, RequestId, Valid,
    durable::{ClassSpec, ClassState, Inspection, State},
    run::RunSource,
    template::Template,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use crate::{
    ControllerStore, NewInstance,
    controller::durables::ClassSource,
    testing::{Result, store, templates, valid_name},
};

const IDLE_MS: u64 = 5000;

const PORT: u16 = 8080;

struct Fixture {
    store: ControllerStore,
    template: Template,
}

impl Fixture {
    fn create() -> Result<Self> {
        let mut store = store()?;
        let (_, captured) = templates::capture(&mut store)?;
        let template = templates::ready(&mut store, &captured)?;
        let mut fixture = Self { store, template };
        fixture.store.create_durable_class(
            RequestId::new(),
            Valid::create(fixture.spec(serde_json::json!({}))?)?,
            fixture.source()?,
            UnixMillis::from_ms(0),
        )?;
        Ok(fixture)
    }

    fn spec(&self, extra: serde_json::Value) -> Result<ClassSpec> {
        let mut definition = serde_json::json!({
            "name":"chat","template":"python","port":PORT,"idle_ms":IDLE_MS,
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        });
        if let (Some(definition), Some(extra)) = (definition.as_object_mut(), extra.as_object()) {
            definition.extend(extra.clone());
        }
        Ok(serde_json::from_value(definition)?)
    }

    fn source(&self) -> Result<ClassSource> {
        let mut sandbox = self.store.find_instance("source")?.spec;
        sandbox.name = valid_name("chat");
        sandbox.exposed_ports = vec![PORT.try_into()?];
        Ok(ClassSource {
            template: self.template.id,
            manifest: ContentDigest::of(b"pinned template manifest"),
            sandbox,
        })
    }

    fn activate(&mut self, key: &str, now: u64) -> Result<Inspection> {
        Ok(self
            .store
            .activate_durable("chat", key, UnixMillis::from_ms(now))?)
    }

    fn advance(&mut self, now: u64) -> Result<Inspection> {
        self.store.advance_durables(UnixMillis::from_ms(now))?;
        Ok(self.store.inspect_durable("chat", "room-1")?)
    }

    // Plays the job controller: turns the sandbox's pending run into an
    // instance and reports it running and ready.
    fn launch(&mut self, inspection: &Inspection) -> Result<Instance> {
        let durable = &inspection.durable;
        let request = RequestId::derived(
            durable.request_id,
            &format!("run/{}", durable.generation + 1),
        );
        let intent = self
            .store
            .get_run_intent(request)?
            .ok_or("missing durable run")?;
        let RunSource::Template { manifest, spec, .. } = intent.source else {
            return Err("wrong durable run source".into());
        };
        let instance = self
            .store
            .create_instance(NewInstance::new(request, *spec).run(NamedCreation {
                run: intent.run,
                manifest,
            }))?
            .instance;
        self.ready(&instance)?;
        Ok(self.store.find_instance(instance.id)?)
    }

    fn ready(&mut self, instance: &Instance) -> Result {
        self.store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        Ok(())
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
    assert!(instance.spec.declares_port(PORT.try_into()?));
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
    fixture.store.observe_instance(
        instance.id,
        stopped_instance.attempt,
        ObservedState::Stopped { outcome: None },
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
    fixture
        .store
        .request_operation(operator.id, RequestId::new(), OperationKind::Stop)?;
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
    let mut spec = fixture.store.find_instance("source")?.spec;
    spec.name = capsid_model::durable::instance_name(&valid_name("chat"), "room-3")?;
    fixture
        .store
        .create_instance(NewInstance::new(RequestId::new(), spec))?;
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
    let spec = fixture.spec(serde_json::json!({"name":"notes"}))?;
    let created = fixture.store.create_durable_class(
        request,
        Valid::create(spec.clone())?,
        fixture.source()?,
        UnixMillis::from_ms(0),
    )?;
    let replayed = fixture.store.create_durable_class(
        request,
        Valid::create(spec.clone())?,
        fixture.source()?,
        UnixMillis::from_ms(0),
    )?;
    assert_eq!(created.id, replayed.id);
    let other = fixture.spec(serde_json::json!({"name":"notes","idle_ms":9000}))?;
    assert!(
        fixture
            .store
            .create_durable_class(
                request,
                Valid::create(other.clone())?,
                fixture.source()?,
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
                fixture.source()?,
                UnixMillis::from_ms(0)
            )
            .is_err()
    );

    let updated = fixture.store.update_durable_class(
        "notes",
        RequestId::new(),
        Valid::create(other)?,
        fixture.source()?,
    )?;
    assert_eq!(updated.revision, 2);
    assert_eq!(updated.spec.idle_ms, 9000);
    let volume = fixture.spec(serde_json::json!({
        "name":"notes","volume":{"size_mib":64,"path":"/data"}
    }))?;
    assert!(
        fixture
            .store
            .update_durable_class(
                "notes",
                RequestId::new(),
                Valid::create(volume)?,
                fixture.source()?
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_class_is_removed_only_without_sandboxes_and_holds_its_template() -> Result {
    let mut fixture = Fixture::create()?;
    let inspection = fixture.store.inspect_template(fixture.template.id)?;
    assert_eq!(inspection.durable_consumers.len(), 1);
    fixture.activate("room-1", 0)?;
    assert!(fixture.store.remove_durable_class("chat").is_err());

    // A sandbox whose run is still pending goes once the run is cancelled,
    // and gives up its key.
    fixture.store.remove_durable("chat", "room-1")?;
    assert_eq!(fixture.advance(10)?.durable.state, State::Removing);
    fixture.store.advance_durables(UnixMillis::from_ms(20))?;
    assert!(fixture.store.inspect_durable("chat", "room-1").is_err());
    assert!(fixture.store.list_durables("chat")?.is_empty());

    let class = fixture.store.remove_durable_class("chat")?;
    assert_eq!(class.state, ClassState::Removed);
    assert!(fixture.store.list_durable_classes()?.is_empty());
    let inspection = fixture.store.inspect_template(fixture.template.id)?;
    assert!(inspection.durable_consumers.is_empty());
    Ok(())
}
