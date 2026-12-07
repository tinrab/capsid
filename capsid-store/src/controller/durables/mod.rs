use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, DurableClassId, DurableId, Instance, InstanceSpec, ObservedState, OperationKind,
    ProjectId, RequestId, Runtime, TemplateId, Valid,
    checkpoint::{self, Checkpoint},
    durable::{
        self, ClassSpec, ClassState, Durable, DurableClass, Idle, Inspection,
        MAX_DURABLES_PER_CLASS, State,
    },
    project::Limit,
    run::{RunSource, State as RunState},
    time::UnixMillis,
    volume,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, events,
        projects::{self, policy, quota},
        templates,
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
};

const INSERT_CLASS: &str = "
    INSERT INTO durable_classes (id, project, name, template, state, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE_CLASS: &str =
    "UPDATE durable_classes SET name = ?2, template = ?3, state = ?4, record = ?5 WHERE id = ?1";

const CLASSES: &str = "
    SELECT record FROM durable_classes
    WHERE state <> 'removed'
        AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
    ORDER BY name";

const NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM durable_classes WHERE name = ?1 AND project = ?2)";

const TEMPLATE_CONSUMERS: &str = "
    SELECT id FROM durable_classes
    WHERE template = ?1 AND state <> 'removed'
        AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))
    ORDER BY id";

const INSERT: &str =
    "INSERT INTO durables (id, project, class, key, state, record) VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE: &str = "UPDATE durables SET key = ?2, state = ?3, record = ?4 WHERE id = ?1";

const BY_ID: &str = "SELECT record FROM durables WHERE id = ?1";

const BY_KEY: &str = "SELECT record FROM durables WHERE class = ?1 AND key = ?2";

const IN_CLASS: &str =
    "SELECT record FROM durables WHERE class = ?1 AND state <> 'removed' ORDER BY key";

const LIVE_IN_CLASS: &str = "SELECT COUNT(*) FROM durables WHERE class = ?1 AND state <> 'removed'";

// The sandboxes with something to do: every one that is neither removed nor
// stopped, and a stopped one that a request woke.
const PENDING: &str = "
    SELECT id FROM durables
    WHERE state <> 'removed'
        AND (state <> 'stopped' OR json_extract(record, '$.active_until') > ?1)
    ORDER BY rowid";

const INSTANCE: &str = "SELECT record FROM instances WHERE project = ?1 AND name = ?2";

const HOLDER: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durables
        WHERE project = ?1 AND state <> 'removed' AND json_extract(record, '$.instance_name') = ?2
    )";

const MOVING: &str = "
    SELECT EXISTS(
        SELECT 1 FROM relocations WHERE instance = ?1 AND state NOT IN ('moved', 'failed')
    )";

const NAME_HELD: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durables
        WHERE class = ?1 AND state <> 'removed' AND json_extract(record, '$.instance_name') = ?2
    ) OR EXISTS(SELECT 1 FROM instances WHERE project = ?3 AND name = ?2)";

// What a class runs: the template it starts from and the instance spec the
// API resolved from it.
pub struct ClassSource {
    pub template: TemplateId,

    pub manifest: ContentDigest,

    pub sandbox: InstanceSpec,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    class: DurableClassId,

    input: String,
}

impl Named for DurableClass {
    type Id = DurableClassId;

    const RESOURCE: Resource = Resource::Durable;

    const BY_ID: &'static str = "
        SELECT record FROM durable_classes
        WHERE id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM durable_classes
        WHERE name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

fn save_class(connection: &Connection, class: &DurableClass) -> Result<()> {
    let live = class.state != ClassState::Removed;
    records::update(
        connection,
        UPDATE_CLASS,
        params![
            class.id,
            live.then_some(&class.spec.name),
            class.template,
            class.state.as_str(),
            records::encode(class)?
        ],
        Resource::Durable,
        class.id,
    )
}

fn save(connection: &Connection, durable: &Durable) -> Result<()> {
    let before: Option<Durable> = records::get(connection, BY_ID, [durable.id])?;
    if before.as_ref() == Some(durable) {
        return Ok(());
    }

    let live = durable.state != State::Removed;
    records::update(
        connection,
        UPDATE,
        params![
            durable.id,
            live.then_some(&durable.key),
            durable.state.as_str(),
            records::encode(durable)?
        ],
        Resource::Durable,
        durable.id,
    )?;
    events::durable(connection, before.as_ref(), durable, UnixMillis::now())
}

fn find(connection: &Connection, id: DurableId) -> Result<Durable> {
    records::find(connection, BY_ID, [id], Resource::Durable, id)
}

fn find_by_key(connection: &Connection, class: &DurableClass, key: &str) -> Result<Durable> {
    records::get(connection, BY_KEY, params![class.id, key])?.ok_or_else(|| {
        StoreError::not_found(Resource::Durable, format!("{}/{key}", class.spec.name))
    })
}

// Whether the sandbox's instance runs an older revision of its class, or a
// restart asked for a new instance.
fn outdated(durable: &Durable, class: &DurableClass) -> bool {
    durable.replace || durable.revision < class.revision
}

fn replayed(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    input: &str,
) -> Result<Option<DurableClass>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Durable,
        request,
        |old: Receipt| (old.input == input).then_some(old.class),
    )?
    .map(|class| named::find_id(connection, &class))
    .transpose()
}

pub(crate) fn template_consumers(
    connection: &Connection,
    scope: Scope,
    template: TemplateId,
) -> Result<Vec<DurableClassId>> {
    records::values(
        connection,
        TEMPLATE_CONSUMERS,
        params![template, scope.glob()],
    )
}

// The request ID of one step of a sandbox's life, the same on every leader.
fn step(durable: &Durable, action: &str) -> RequestId {
    RequestId::derived(durable.request_id, action)
}

// An operation that ends the current instance.
fn generation_step(durable: &Durable, action: &str) -> RequestId {
    step(durable, &format!("{action}/{}", durable.generation))
}

// An operation on the current instance in the current cycle; an instance
// that replaces another starts its operations afresh.
fn cycle_step(durable: &Durable, action: &str) -> RequestId {
    step(
        durable,
        &format!("{action}/{}/{}", durable.generation, durable.cycle),
    )
}

// The run that makes the sandbox's next instance.
fn run_request(durable: &Durable) -> RequestId {
    step(durable, &format!("run/{}", durable.generation + 1))
}

impl ControllerStore {
    pub fn list_durable_classes(&self) -> Result<Vec<DurableClass>> {
        records::list(&self.connection, CLASSES, [self.scope.glob()])
    }

    pub fn find_durable_class(
        &self,
        target: impl Into<Target<DurableClassId>>,
    ) -> Result<DurableClass> {
        named::find_named(&self.connection, self.scope, target)
    }

    // The class a retried create or update already made.
    pub fn replay_durable_class(
        &self,
        request: RequestId,
        target: Option<&str>,
        spec: &ClassSpec,
    ) -> Result<Option<DurableClass>> {
        let input = records::encode(&(target, spec))?;
        replayed(&self.connection, self.scope, request, &input)
    }

    pub fn create_durable_class(
        &mut self,
        request: RequestId,
        spec: Valid<ClassSpec>,
        source: ClassSource,
        now: UnixMillis,
    ) -> Result<DurableClass> {
        let project = self.project();
        let spec = spec.into_inner();
        let input = records::encode(&(None::<&str>, &spec))?;
        let tx = self.connection.write()?;
        if let Some(class) = replayed(&tx, self.scope, request, &input)? {
            return Ok(class);
        }

        quota::admit_record(&tx, self.home, project, Limit::DurableClasses)?;
        admit_source(&tx, self.home, project, &spec, &source)?;
        if records::exists(&tx, NAME_TAKEN, params![&spec.name, project])? {
            return Err(StoreError::conflict("durable class name is already owned"));
        }

        let class = DurableClass {
            created_by: self.actor.clone(),
            id: DurableClassId::new(),
            project,
            request_id: request,
            revision: 1,
            spec,
            template: source.template,
            manifest: source.manifest,
            sandbox: source.sandbox,
            state: ClassState::Active,
            created_at: now,
        };
        tx.prepare_cached(INSERT_CLASS)?.execute(params![
            class.id,
            project,
            class.spec.name,
            class.template,
            class.state.as_str(),
            records::encode(&class)?
        ])?;
        let receipt = Receipt {
            class: class.id,
            input,
        };
        receipts::insert(&tx, self.scope, RequestKind::Durable, request, &receipt)?;
        tx.commit()?;
        Ok(class)
    }

    // Updates the class, which keeps its name, volume, and node. A change to
    // what the sandboxes run makes a new revision, which each sandbox moves to
    // when it next starts.
    pub fn update_durable_class(
        &mut self,
        target: &str,
        request: RequestId,
        spec: Valid<ClassSpec>,
        source: ClassSource,
    ) -> Result<DurableClass> {
        let spec = spec.into_inner();
        let input = records::encode(&(Some(target), &spec))?;
        let tx = self.connection.write()?;
        if let Some(class) = replayed(&tx, self.scope, request, &input)? {
            return Ok(class);
        }

        let mut class: DurableClass = named::find_named(&tx, self.scope, Target::parse(target))?;
        if class.state != ClassState::Active {
            return Err(StoreError::conflict("the durable class is removed"));
        }

        if spec.name != class.spec.name {
            return Err(StoreError::invalid("a durable class cannot be renamed"));
        }

        if spec.volume != class.spec.volume || spec.node != class.spec.node {
            return Err(StoreError::invalid(
                "a durable class keeps its volume and node; make a new class to change them",
            ));
        }

        admit_source(&tx, self.home, class.project, &spec, &source)?;
        // When a sandbox stops and how long a request waits apply at once;
        // a change to what its instance runs makes a new revision.
        let mut runs = spec.clone();
        runs.idle_ms = class.spec.idle_ms;
        runs.idle = class.spec.idle;
        runs.ready_timeout_ms = class.spec.ready_timeout_ms;
        if runs != class.spec
            || source.template != class.template
            || source.manifest != class.manifest
            || source.sandbox != class.sandbox
        {
            class.revision += 1;
        }

        class.spec = spec;
        class.template = source.template;
        class.manifest = source.manifest;
        class.sandbox = source.sandbox;
        save_class(&tx, &class)?;
        let receipt = Receipt {
            class: class.id,
            input,
        };
        receipts::insert(&tx, self.scope, RequestKind::Durable, request, &receipt)?;
        tx.commit()?;
        Ok(class)
    }

    // Removes a class that holds no sandboxes; `durable rm` removes those.
    pub fn remove_durable_class(&mut self, target: &str) -> Result<DurableClass> {
        let tx = self.connection.write()?;
        let mut class: DurableClass = named::find_named(&tx, self.scope, Target::parse(target))?;
        if class.state == ClassState::Removed {
            return Ok(class);
        }

        let live = records::count(&tx, LIVE_IN_CLASS, [class.id])?;
        if live > 0 {
            return Err(StoreError::conflict(format!(
                "durable class {} still holds {live} sandboxes; remove them first",
                class.spec.name
            )));
        }

        class.state = ClassState::Removed;
        save_class(&tx, &class)?;
        tx.commit()?;
        Ok(class)
    }

    pub fn list_durables(&self, class: &str) -> Result<Vec<Durable>> {
        let class = self.find_durable_class(Target::parse(class))?;
        records::list(&self.connection, IN_CLASS, [class.id])
    }

    pub fn inspect_durable(&self, class: &str, key: &str) -> Result<Inspection> {
        let class = self.find_durable_class(Target::parse(class))?;
        self.inspection(find_by_key(&self.connection, &class, key)?)
    }

    fn inspection(&self, durable: Durable) -> Result<Inspection> {
        let instance = current_instance(&self.connection, &durable)?;
        Ok(Inspection { durable, instance })
    }

    // Keeps the sandbox for `key` up for the class's idle time from now,
    // creating it on first use, and takes the first step toward running it.
    // `local` is as for `advance_durables`.
    pub fn activate_durable(
        &mut self,
        class: &str,
        key: &str,
        now: UnixMillis,
        local: impl Fn(&Instance) -> bool,
    ) -> Result<Inspection> {
        let tx = self.connection.write()?;
        let record: DurableClass = named::find_named(&tx, self.scope, Target::parse(class))?;
        if record.state != ClassState::Active {
            return Err(StoreError::conflict("the durable class is removed"));
        }

        let project = projects::find(&tx, record.project)?;
        quota::check_removal(&project)?;
        if project.suspension.is_some() {
            return Err(StoreError::conflict(format!(
                "project {} is suspended",
                project.name
            )));
        }

        let existing: Option<Durable> = records::get(&tx, BY_KEY, params![record.id, key])?;
        let mut durable = match existing {
            Some(durable) => durable,
            None => {
                let instance_name = durable::instance_name(&record.spec.name, key)?;
                records::ensure_capacity(
                    &tx,
                    LIVE_IN_CLASS,
                    [record.id],
                    u64::from(MAX_DURABLES_PER_CLASS),
                    StoreError::quota_exceeded("the durable class holds its maximum of sandboxes"),
                )?;
                // Another key's hash or an instance of the project's own may
                // hold the name; the sandbox would then adopt an instance that
                // is not its own.
                let taken = records::exists(
                    &tx,
                    NAME_HELD,
                    params![record.id, instance_name, record.project],
                )?;
                if taken {
                    return Err(StoreError::conflict(format!(
                        "instance name {instance_name} for this key is already taken"
                    )));
                }

                let durable = Durable {
                    id: DurableId::new(),
                    class: record.id,
                    project: record.project,
                    key: key.to_owned(),
                    instance_name,
                    request_id: RequestId::internal(),
                    revision: record.revision,
                    generation: 0,
                    cycle: 0,
                    volume: None,
                    instance: None,
                    checkpoint: None,
                    checkpoint_error: None,
                    state: State::Creating,
                    replace: false,
                    active_until: now,
                    blocked: None,
                    created_at: now,
                };
                tx.prepare_cached(INSERT)?.execute(params![
                    durable.id,
                    durable.project,
                    durable.class,
                    durable.key,
                    durable.state.as_str(),
                    records::encode(&durable)?
                ])?;
                events::durable(&tx, None, &durable, now)?;
                durable
            }
        };
        if durable.state == State::Removing {
            return Err(StoreError::conflict("the durable sandbox is being removed"));
        }

        durable.active_until = durable.active_until.max(now.after(record.spec.idle_ms));
        save(&tx, &durable)?;
        tx.commit()?;
        self.advance_durable(durable.id, now, &local)?;
        self.inspection(find(&self.connection, durable.id)?)
    }

    // Replaces the sandbox's instance when it next starts; a running one
    // stops now.
    pub fn restart_durable(&mut self, class: &str, key: &str) -> Result<Durable> {
        self.change_durable(class, key, |durable| {
            durable.replace = true;
            if durable.state == State::Running {
                durable.state = State::Stopping;
            }
        })
    }

    // Removes the sandbox's instance and volume; the key starts fresh after.
    pub fn remove_durable(&mut self, class: &str, key: &str) -> Result<Durable> {
        self.change_durable(class, key, |durable| {
            if durable.state != State::Removed {
                durable.state = State::Removing;
            }
        })
    }

    pub(crate) fn remove_durable_by_id(&mut self, id: DurableId) -> Result<Durable> {
        let tx = self.connection.write()?;
        let mut durable = find(&tx, id)?;
        if durable.state != State::Removed {
            durable.state = State::Removing;
            save(&tx, &durable)?;
        }

        tx.commit()?;
        Ok(durable)
    }

    fn change_durable(
        &mut self,
        class: &str,
        key: &str,
        change: impl FnOnce(&mut Durable),
    ) -> Result<Durable> {
        let tx = self.connection.write()?;
        let record: DurableClass = named::find_named(&tx, self.scope, Target::parse(class))?;
        let mut durable = find_by_key(&tx, &record, key)?;
        change(&mut durable);
        save(&tx, &durable)?;
        tx.commit()?;
        Ok(durable)
    }

    // Takes the next step for every sandbox that has one: starting, stopping
    // an idle one, replacing an outdated one, and removing. Each runs in its
    // project, as a request of that project would. `local` tells whether an
    // instance on this host may start again, which only its worker knows.
    pub fn advance_durables(
        &mut self,
        now: UnixMillis,
        local: impl Fn(&Instance) -> bool,
    ) -> Result<()> {
        let scope = self.scope;
        let pending: Vec<DurableId> = records::values(&self.connection, PENDING, [now])?;
        for id in pending {
            let durable = find(&self.connection, id)?;
            self.set_scope(Scope::Project(durable.project));
            let advanced = self.advance_durable(id, now, &local);
            self.set_scope(scope);
            advanced?;
        }
        Ok(())
    }

    fn advance_durable(
        &mut self,
        id: DurableId,
        now: UnixMillis,
        local: &dyn Fn(&Instance) -> bool,
    ) -> Result<()> {
        let before = find(&self.connection, id)?;
        let class: DurableClass = named::find_id(&self.connection, &before.class)?;
        let mut durable = before.clone();
        let blocked = match self.advance(&mut durable, &class, now, local) {
            Ok(waiting) => waiting,
            Err(error) => Some(error.to_string()),
        };
        durable.blocked = blocked;
        if durable != before {
            let tx = self.connection.write()?;
            // A request may have moved the idle time while this step ran.
            let current = find(&tx, id)?;
            durable.active_until = current.active_until.max(durable.active_until);
            if current.state == State::Removing && durable.state != State::Removed {
                durable.state = State::Removing;
            }

            save(&tx, &durable)?;
            tx.commit()?;
        }
        Ok(())
    }

    // One step of the sandbox's life; returns what it waits for, if anything.
    fn advance(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        now: UnixMillis,
        local: &dyn Fn(&Instance) -> bool,
    ) -> Result<Option<String>> {
        // A move or a drain replaces the instance under the same name; the
        // sandbox follows once it is done.
        if let Some(moving) = durable.instance
            && records::exists(&self.connection, MOVING, [moving])?
        {
            return Ok(Some("its instance is moving to another worker".to_owned()));
        }

        let instance = current_instance(&self.connection, durable)?;
        match (&instance, durable.instance) {
            (Some(current), previous) if previous != Some(current.id) => {
                durable.instance = Some(current.id);
                durable.generation += 1;
                // A move or a restore after a lost worker brings the volume
                // under a new ID.
                if let Some(mount) = current.spec.mounts.first() {
                    durable.volume = Some(mount.volume);
                }
            }
            (None, Some(_)) => durable.instance = None,
            _ => {}
        }

        self.settle_checkpoint(durable, instance.as_ref())?;
        let idle = now >= durable.active_until;
        // The idle time counts from when the sandbox is ready, so a slow boot
        // does not stop it under the request that waits for it.
        let ready_until = now.after(class.spec.idle_ms);
        match durable.state {
            State::Creating => self.create(durable, class, instance.as_ref()),
            // No request still waits for a sandbox that is not ready this
            // long after its idle time.
            State::Starting
                if let Some(current) = &instance
                    && now >= durable.active_until.after(class.spec.ready_timeout_ms) =>
            {
                durable.state = State::Stopping;
                self.stop(durable, current)?;
                Ok(None)
            }
            State::Starting => self.start(durable, instance.as_ref(), ready_until, local),
            State::Running => {
                match &instance {
                    None => durable.state = State::Stopped,
                    Some(current) if idle => {
                        durable.state = State::Stopping;
                        self.idle_stop(durable, class, current)?;
                    }
                    // An operator or a project suspension stopped it; the
                    // next request starts it again.
                    Some(current) if current.desired != DesiredState::Running => {
                        durable.state = State::Stopped;
                    }
                    // It crashed; start it again now.
                    Some(current) if !current.serves_traffic() => {
                        durable.cycle += 1;
                        durable.state = State::Starting;
                    }
                    Some(_) => {}
                }
                Ok(None)
            }
            State::Stopping => {
                match &instance {
                    None => durable.state = State::Stopped,
                    Some(current) => {
                        self.stop(durable, current)?;
                        if matches!(
                            current.observed,
                            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                        ) {
                            durable.state = State::Stopped;
                        }
                    }
                }
                Ok(None)
            }
            State::Stopped if idle => {
                // A move started its instance again after it stopped.
                if let Some(current) = &instance
                    && current.desired == DesiredState::Running
                {
                    durable.state = State::Stopping;
                    self.stop(durable, current)?;
                }
                Ok(None)
            }
            State::Stopped => self.wake(durable, class, instance.as_ref(), ready_until, local),
            State::Removing => self.dismantle(durable, instance.as_ref()),
            State::Removed => Ok(None),
        }
    }

    fn create(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        instance: Option<&Instance>,
    ) -> Result<Option<String>> {
        if instance.is_some() {
            durable.state = State::Starting;
            return Ok(None);
        }

        let mut node = class.spec.node;
        if let Some(spec) = &class.spec.volume {
            let volume = match durable.volume {
                Some(volume) => self.find_volume(volume)?,
                None => {
                    let created = self.create_volume_with(
                        step(durable, "volume"),
                        Valid::create(volume::Spec {
                            name: durable.instance_name.clone(),
                            size_mib: spec.size_mib,
                            uid: spec.uid,
                            gid: spec.gid,
                            filesystem: volume::Filesystem::default(),
                            runtime: class.sandbox.runtime,
                        })?,
                        class.spec.node,
                        None,
                        spec.backups.clone().map(Valid::create).transpose()?,
                    )?;
                    durable.volume = Some(created.id);
                    created
                }
            };
            if volume.state != volume::State::Ready {
                return Ok(Some(format!("its volume is {}", volume.state)));
            }

            // A drain may have moved the volume off the class's node.
            node = volume.worker;
        }

        let run = class
            .spec
            .run(durable.instance_name.clone(), durable.volume);
        let mut spec = class.sandbox.clone();
        spec.name = run.name.clone();
        spec.mounts = self.resolve_mounts(&run.launch.mounts)?;
        let source = RunSource::Template {
            template: class.template,
            manifest: class.manifest.clone(),
            spec: Box::new(spec),
        };
        self.begin_run_on(run_request(durable), run, source, node)?;
        durable.revision = class.revision;
        durable.replace = false;
        durable.state = State::Starting;
        Ok(None)
    }

    fn start(
        &mut self,
        durable: &mut Durable,
        instance: Option<&Instance>,
        ready_until: UnixMillis,
        local: &dyn Fn(&Instance) -> bool,
    ) -> Result<Option<String>> {
        let Some(current) = instance else {
            return Ok(match self.get_run_intent(run_request(durable))? {
                Some(intent) => match intent.state {
                    RunState::Pending {
                        blocked: Some(blocked),
                        ..
                    } => Some(format!("its run is pending: {}", blocked.reason)),
                    RunState::Pending { stage, .. } => {
                        Some(format!("its run is pending: {stage:?}"))
                    }
                    RunState::Failed { reason } => {
                        durable.state = State::Stopped;
                        Some(format!("its run failed: {reason}"))
                    }
                    RunState::Cancelled => {
                        durable.state = State::Stopped;
                        Some("its run was cancelled".to_owned())
                    }
                    RunState::Created { .. } => None,
                },
                None => {
                    durable.state = State::Creating;
                    None
                }
            });
        };
        if current.desired != DesiredState::Running {
            if !self.restartable(current, local)? {
                return Ok(Some("waiting for its last attempt to end".to_owned()));
            }

            let request = cycle_step(durable, "start");
            self.service_request(current.id, request, OperationKind::Start)?;
        }

        if current.serves_traffic() {
            durable.state = State::Running;
            durable.active_until = durable.active_until.max(ready_until);
            return Ok(None);
        }

        Ok(match &current.observed {
            ObservedState::Failed { .. } => Some("its instance failed".to_owned()),
            _ => None,
        })
    }

    // Captures an idle checkpoint, which stops the instance, when the class
    // asks for one; a checkpoint that cannot start leaves a plain stop.
    fn idle_stop(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        instance: &Instance,
    ) -> Result<()> {
        if class.spec.idle == Idle::Checkpoint && durable.checkpoint.is_none() {
            let request = cycle_step(durable, "checkpoint");
            match self.create_idle_checkpoint(request, instance) {
                Ok(record) => {
                    durable.checkpoint = Some(record.id);
                    durable.checkpoint_error = None;
                }
                Err(error) => durable.checkpoint_error = Some(error.to_string()),
            }
        }
        self.stop(durable, instance)
    }

    // Follows the idle checkpoint: forgets one that failed or is gone, and
    // discards one the instance no longer resumes from, because it was
    // restored, it ran again, or a move replaced it.
    fn settle_checkpoint(
        &mut self,
        durable: &mut Durable,
        instance: Option<&Instance>,
    ) -> Result<()> {
        let Some(id) = durable.checkpoint else {
            return Ok(());
        };
        let record = self.find_checkpoint(id)?;
        match &record.state {
            checkpoint::State::Failed { error, .. } => {
                durable.checkpoint = None;
                durable.checkpoint_error = Some(error.clone());
            }
            checkpoint::State::Deleted => durable.checkpoint = None,
            checkpoint::State::Ready
                if !instance.is_some_and(|current| {
                    current.id == record.instance && current.attempt == record.source_attempt
                }) =>
            {
                // A restore that failed leaves its reason on the checkpoint.
                if let Some(error) = &record.last_error {
                    durable.checkpoint_error = Some(error.clone());
                }

                self.discard_checkpoint(durable, &record)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn restartable(&self, instance: &Instance, local: &dyn Fn(&Instance) -> bool) -> Result<bool> {
        if instance.worker.is_some() {
            self.remote_restart_ready(instance)
        } else {
            Ok(local(instance))
        }
    }

    fn discard_checkpoint(&mut self, durable: &Durable, record: &Checkpoint) -> Result<()> {
        if matches!(record.state, checkpoint::State::Ready) {
            let request = step(durable, &format!("checkpoint/{}/remove", record.id));
            self.remove_checkpoint(record.id, request)?;
        }
        Ok(())
    }

    fn stop(&mut self, durable: &Durable, instance: &Instance) -> Result<()> {
        if instance.desired == DesiredState::Running {
            let request = cycle_step(durable, "stop");
            self.service_request(instance.id, request, OperationKind::Stop)?;
        }
        Ok(())
    }

    // A stopped sandbox a request woke: replaced first when outdated.
    fn wake(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        instance: Option<&Instance>,
        ready_until: UnixMillis,
        local: &dyn Fn(&Instance) -> bool,
    ) -> Result<Option<String>> {
        let Some(current) = instance else {
            durable.state = State::Creating;
            return self.create(durable, class, None);
        };
        if let Some(id) = durable.checkpoint {
            let record = self.find_checkpoint(id)?;
            if !matches!(record.state, checkpoint::State::Ready) {
                return Ok(Some("its idle checkpoint is not ready".to_owned()));
            }

            // An outdated instance is replaced instead of resumed.
            if outdated(durable, class) {
                self.discard_checkpoint(durable, &record)?;
                return Ok(Some("discarding its idle checkpoint".to_owned()));
            }

            if !self.restartable(current, local)? {
                return Ok(Some("waiting for its last attempt to end".to_owned()));
            }

            durable.cycle += 1;
            let request = cycle_step(durable, "restore");
            return match self.restore_idle_checkpoint(id, request) {
                Ok(_) => {
                    durable.state = State::Starting;
                    Ok(None)
                }
                Err(error) => {
                    durable.checkpoint_error = Some(error.to_string());
                    self.discard_checkpoint(durable, &record)?;
                    Ok(Some("discarding its idle checkpoint".to_owned()))
                }
            };
        }

        if outdated(durable, class) {
            if current.desired != DesiredState::Absent {
                let request = generation_step(durable, "replace");
                self.service_request(current.id, request, OperationKind::Remove)?;
            }
            return Ok(Some("replacing its instance".to_owned()));
        }

        durable.cycle += 1;
        durable.state = State::Starting;
        self.start(durable, Some(current), ready_until, local)
    }

    // Removes the instance, then the volume, then the sandbox.
    fn dismantle(
        &mut self,
        durable: &mut Durable,
        instance: Option<&Instance>,
    ) -> Result<Option<String>> {
        if let Some(id) = durable.checkpoint {
            let record = self.find_checkpoint(id)?;
            self.discard_checkpoint(durable, &record)?;
            return Ok(Some("discarding its idle checkpoint".to_owned()));
        }

        if let Some(current) = instance {
            if current.desired != DesiredState::Absent {
                let stopped = current.desired == DesiredState::Stopped
                    || matches!(
                        current.observed,
                        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                    );
                let (action, label) = if stopped {
                    (OperationKind::Remove, "remove")
                } else {
                    (OperationKind::Stop, "remove-stop")
                };
                let request = generation_step(durable, label);
                self.service_request(current.id, request, action)?;
            }
            return Ok(Some("removing its instance".to_owned()));
        }

        if let Some(intent) = self.get_run_intent(run_request(durable))?
            && matches!(intent.state, RunState::Pending { .. })
        {
            self.cancel_run(intent.request_id)?;
            return Ok(Some("cancelling its run".to_owned()));
        }

        if let Some(volume) = durable.volume {
            match self.find_volume(volume) {
                Ok(found) if found.state == volume::State::Removed => {}
                Ok(_) => {
                    self.remove_volume(volume, step(durable, "volume/remove"))?;
                    return Ok(Some("removing its volume".to_owned()));
                }
                Err(StoreError::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }

        durable.state = State::Removed;
        Ok(None)
    }
}

fn admit_source(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &ClassSpec,
    source: &ClassSource,
) -> Result<()> {
    if spec.idle == Idle::Checkpoint && source.sandbox.runtime != Runtime::Firecracker {
        return Err(StoreError::invalid(
            "idle checkpoints require the firecracker runtime",
        ));
    }

    let run = RunSource::Template {
        template: source.template,
        manifest: source.manifest.clone(),
        spec: Box::new(source.sandbox.clone()),
    };
    templates::admit_source(connection, &run)?;
    policy::check(connection, home, project, &source.sandbox)
}

// Whether the instance serves a durable sandbox.
pub(crate) fn holds(connection: &Connection, instance: &Instance) -> Result<bool> {
    records::exists(
        connection,
        HOLDER,
        params![instance.project, instance.spec.name],
    )
}

// The live instance that holds the sandbox's name.
fn current_instance(connection: &Connection, durable: &Durable) -> Result<Option<Instance>> {
    records::get(
        connection,
        INSTANCE,
        params![durable.project, durable.instance_name],
    )
}

#[cfg(test)]
mod tests;
