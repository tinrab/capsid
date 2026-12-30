mod shards;

use std::mem;

use capsid_core::{ErrorReport as _, units::SECOND_MS};
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, DurableClassId, DurableId, Instance, InstanceSpec, Name, NodeId, ObservedState,
    OperationKind, ProjectId, RequestId, RunSpec, Valid,
    checkpoint::{self, Checkpoint},
    durable::{
        self, Activity, Backing, ClassSpec, ClassState, Durable, DurableClass, Idle, Inspection,
        KeyAlarm, KeySize, MAX_DURABLES_PER_CLASS, Shard, State,
    },
    event::{Detail, Kind as EventKind},
    private_network::Seat,
    profile::Ceiling,
    project::Limit,
    run::{RunSource, State as RunState},
    time::UnixMillis,
    volume::{self, Claim},
};
use capsid_placement::Candidate;
use capsid_protocol::guest::{DURABLE_CLASS_VARIABLE, DURABLE_KEY_VARIABLE};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

pub(crate) use self::shards::{
    class_sizes, durable_routes, forget as forget_shard_replicas, host_classes,
    kept_alone as shards_kept_alone, owner, report_objects, shard_routes, stored_mib,
};
use self::shards::{gone, storage_class_exists};
use crate::{
    controller::{
        ControllerStore, bundles, events, leaving, measures,
        placement::{self, NewVolumes},
        projects::{self, policy, quota},
        reach::WorkerContact,
        relocations,
        runs::NewInstance,
        volumes::{self, VolumeInput, growth},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const INSERT_DURABLE_CLASS: &str = "
    INSERT INTO durable_classes (id, project, name, state, record)
    VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE_DURABLE_CLASS: &str =
    "UPDATE durable_classes SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

const LIST_DURABLE_CLASSES: &str = concat!(
    "
    SELECT record FROM durable_classes
    WHERE state <> 'removed'
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY name"
);

// A live class of the project that a script backs.
const CLASS_BACKED_BY: &str = "
    SELECT name FROM durable_classes
    WHERE project = ?1 AND state <> 'removed' AND json_extract(record, '$.spec.script') = ?2
    ORDER BY name LIMIT 1";

const INSERT_DURABLE: &str =
    "INSERT INTO durables (id, project, class, key, state, record) VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE_DURABLE: &str = "UPDATE durables SET key = ?2, state = ?3, record = ?4 WHERE id = ?1";

const DURABLE_BY_ID: &str = "SELECT record FROM durables WHERE id = ?1";

const DURABLE_BY_KEY: &str = "SELECT record FROM durables WHERE class = ?1 AND key = ?2";

const LIST_DURABLES: &str =
    "SELECT record FROM durables WHERE class = ?1 AND state <> 'removed' ORDER BY key";

const COUNT_DURABLES: &str =
    "SELECT COUNT(*) FROM durables WHERE class = ?1 AND state <> 'removed'";

// The sandboxes with something to do: every one that is neither removed nor
// stopped, a stopped one that a request or its alarm woke, and one that left
// instances on a gone worker.
const LIST_PENDING_DURABLES: &str = "
    SELECT id FROM durables
    WHERE (state <> 'removed'
            AND (state <> 'stopped'
                OR json_extract(record, '$.active_until') > ?1
                OR json_extract(record, '$.alarm_at') <= ?1))
        OR json_array_length(record, '$.abandoned') > 0
    ORDER BY rowid";

// A sandbox that stays up at least this much longer is reached without a
// write; its worker's reports of the requests keep it up from there.
const REACH_MARGIN_MS: u64 = 5 * SECOND_MS;

// The sandboxes whose current instance runs on a worker.
const LIST_DURABLES_ON_WORKER: &str = "
    SELECT d.record FROM durables d
    JOIN instances i ON i.id = json_extract(d.record, '$.instance')
    WHERE d.state NOT IN ('removed', 'removing')
        AND i.state <> 'removed' AND json_extract(i.record, '$.worker') = ?1
    ORDER BY d.rowid";

const DURABLE_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM durables WHERE state <> 'removed')";

const INSTANCE_BY_NAME: &str = "SELECT record FROM instances WHERE project = ?1 AND name = ?2";

const HOLDS_INSTANCE: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durables
        WHERE project = ?1 AND state <> 'removed' AND json_extract(record, '$.instance_name') = ?2
    )";

const INSTANCE_NAME_TAKEN: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durables
        WHERE class = ?1 AND state <> 'removed' AND json_extract(record, '$.instance_name') = ?2
    ) OR EXISTS(SELECT 1 FROM instances WHERE project = ?3 AND name = ?2)";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    class: DurableClassId,

    input: String,
}

named::named!(DurableClass {
    id: DurableClassId,
    resource: DurableClass,
    table: "durable_classes"
});

impl events::Evented for Durable {
    const KIND: EventKind = EventKind::Durable;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.key.clone())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if let Some(instance) = after.instance
            && before.and_then(|before| before.instance) != Some(instance)
        {
            details.push(Detail::Instance { instance });
        }
        details
    }
}

fn update_class(connection: &Connection, class: &DurableClass) -> Result<()> {
    let live = class.state != ClassState::Removed;
    records::update(
        connection,
        UPDATE_DURABLE_CLASS,
        params![
            class.id,
            live.then_some(&class.spec.name),
            class.state.as_str(),
            records::encode(class)?
        ],
        Resource::DurableClass,
        class.id,
    )
}

fn insert(connection: &Connection, durable: &Durable, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_DURABLE,
        params![
            durable.id,
            durable.project,
            durable.class,
            durable.key,
            durable.state.as_str(),
            records::encode(durable)?
        ],
    )?;
    events::record(connection, None, durable, now)
}

fn update(connection: &Connection, durable: &Durable, now: UnixMillis) -> Result<()> {
    let before: Option<Durable> = records::get(connection, DURABLE_BY_ID, [durable.id])?;
    if before.as_ref() == Some(durable) {
        return Ok(());
    }

    let live = durable.state != State::Removed;
    records::update(
        connection,
        UPDATE_DURABLE,
        params![
            durable.id,
            live.then_some(&durable.key),
            durable.state.as_str(),
            records::encode(durable)?
        ],
        Resource::Durable,
        durable.id,
    )?;
    events::record(connection, before.as_ref(), durable, now)
}

// The instance spec of an image class's sandboxes; a script class has none.
fn sandbox(class: &DurableClass) -> Result<&InstanceSpec> {
    class.sandbox.as_ref().ok_or_else(|| script_backed(class))
}

fn script_backed(class: &DurableClass) -> StoreError {
    StoreError::unsupported(format!(
        "durable class {} is backed by a script; its durables have no sandboxes",
        class.spec.name
    ))
}

// Refuses a class whose durables are not sandbox records.
fn with_sandboxes(class: &DurableClass) -> Result<()> {
    if class.spec.is_script() {
        return Err(script_backed(class));
    }
    Ok(())
}

// Whether a class may go from one claim to the other, which its objects have
// volumes of.
fn check_volume(current: Option<&Claim>, next: Option<&Claim>) -> Result<()> {
    match (current, next) {
        (None, None) => Ok(()),
        (Some(current), Some(next)) if next.size_mib < current.size_mib => Err(
            StoreError::invalid("the volumes of a durable class don't shrink"),
        ),
        (Some(current), Some(next))
            if *next
                == (Claim {
                    size_mib: next.size_mib,
                    ..current.clone()
                }) =>
        {
            Ok(())
        }
        _ => Err(StoreError::invalid(
            "a durable class keeps its volume, whose size alone can change; make a new class to change it",
        )),
    }
}

// Checks what the spec's backing needs: the resolved image of an image class,
// or the script of a script class in the project.
fn admit_backing(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &ClassSpec,
    sandbox: Option<&InstanceSpec>,
) -> Result<()> {
    bundles::check(connection, project, &spec.bundles)?;
    match (spec.backing()?, sandbox) {
        (Backing::Image { .. }, Some(sandbox)) => {
            admit_sandbox(connection, home, project, spec, sandbox)
        }
        (Backing::Image { .. }, None) => Err(StoreError::internal(
            "an image class reaches the store without its resolved image",
        )),
        // The script may come later, so that its first version can bind the
        // class; requests fail until it has an active version.
        (Backing::Script { .. }, None) => Ok(()),
        (Backing::Script { .. }, Some(_)) => Err(StoreError::internal(
            "a script class reaches the store with a resolved image",
        )),
    }
}

fn find(connection: &Connection, id: DurableId) -> Result<Durable> {
    records::find(connection, DURABLE_BY_ID, [id], Resource::Durable, id)
}

fn find_by_key(connection: &Connection, class: &DurableClass, key: &str) -> Result<Durable> {
    records::find(
        connection,
        DURABLE_BY_KEY,
        params![class.id, key],
        Resource::Durable,
        format!("{}/{key}", class.spec.name),
    )
}

// Whether the sandbox's instance runs an older revision of its class, or a
// restart asked for a new instance.
fn outdated(durable: &Durable, class: &DurableClass) -> bool {
    durable.replace || durable.revision < class.revision
}

// What a retry of a create, or of an update of `target`, must repeat.
fn input(target: Option<&Target<DurableClassId>>, spec: &ClassSpec) -> Result<String> {
    records::encode(&(target.map(ToString::to_string), spec))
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

// What one pass over the sandboxes knows of the workers.
struct Pass<'a> {
    now: UnixMillis,

    candidates: &'a [Candidate],

    contacts: &'a [WorkerContact],
}

impl ControllerStore {
    pub fn list_durable_classes(&self) -> Result<Vec<DurableClass>> {
        records::list(&self.connection, LIST_DURABLE_CLASSES, [self.scope.glob()])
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
        target: Option<&Target<DurableClassId>>,
        spec: &ClassSpec,
    ) -> Result<Option<DurableClass>> {
        let input = input(target, spec)?;
        replayed(&self.connection, self.scope, request, &input)
    }

    // Creates a class; an image class comes with the image the API resolved,
    // and a script class gets its shards, without owners.
    pub fn create_durable_class(
        &mut self,
        request: RequestId,
        spec: Valid<ClassSpec>,
        sandbox: Option<InstanceSpec>,
        now: UnixMillis,
    ) -> Result<DurableClass> {
        let project = self.project();
        let mut spec = spec.into_inner();
        let input = input(None, &spec)?;
        let tx = self.connection.write()?;
        if let Some(class) = replayed(&tx, self.scope, request, &input)? {
            return Ok(class);
        }

        named::ensure_free::<DurableClass>(&tx, project, spec.name.as_str())?;
        quota::admit_record(&tx, self.home, project, Limit::DurableClasses)?;
        projects::terms_for(&tx, project, self.home)?.admit_durable_class(&mut spec)?;
        admit_backing(&tx, self.home, project, &spec, sandbox.as_ref())?;

        let class = DurableClass {
            created_by: self.actor.clone(),
            id: DurableClassId::new(),
            project,
            request_id: request,
            revision: 1,
            last_generation: 0,
            spec,
            sandbox,
            state: ClassState::Active,
            created_at: now,
        };
        records::execute(
            &tx,
            INSERT_DURABLE_CLASS,
            params![
                class.id,
                project,
                class.spec.name,
                class.state.as_str(),
                records::encode(&class)?
            ],
        )?;
        if class.spec.has_shards() {
            shards::create(&tx, &class, now)?;
        }

        let receipt = Receipt {
            class: class.id,
            input,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Durable,
            request,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(class)
    }

    // Updates the class, which keeps its name, backing, volume, node, and
    // shards. A change to what the durables run makes a new revision, which
    // each sandbox moves to when it next starts.
    pub fn update_durable_class(
        &mut self,
        target: impl Into<Target<DurableClassId>>,
        request: RequestId,
        spec: Valid<ClassSpec>,
        sandbox: Option<InstanceSpec>,
        now: UnixMillis,
    ) -> Result<DurableClass> {
        let target = target.into();
        let mut spec = spec.into_inner();
        let input = input(Some(&target), &spec)?;
        let tx = self.connection.write()?;
        if let Some(class) = replayed(&tx, self.scope, request, &input)? {
            return Ok(class);
        }

        let mut class: DurableClass = named::find_named(&tx, self.scope, target)?;
        if class.state != ClassState::Active {
            return Err(StoreError::conflict("the durable class is removed"));
        }

        if spec.name != class.spec.name {
            return Err(StoreError::invalid("a durable class cannot be renamed"));
        }

        check_volume(class.spec.volume.as_ref(), spec.volume.as_ref())?;

        if spec.is_script() != class.spec.is_script() {
            return Err(StoreError::invalid(
                "a durable class keeps its backing; make a new class to change it",
            ));
        }

        // What the class was created with stays when the change leaves it
        // out.
        if spec.shards.is_none() {
            spec.shards = class.spec.shards;
        }

        if spec.is_script() && spec.storage_mib.is_none() {
            spec.storage_mib = class.spec.storage_mib;
        }

        if let Some(storage_mib) = spec.storage_mib {
            projects::terms_for(&tx, class.project, self.home)?
                .check(Ceiling::DurableStorageMib, u64::from(storage_mib))?;
        }

        if spec.has_shards() != class.spec.has_shards() {
            return Err(StoreError::invalid(
                "a durable class keeps whether it has storage; make a new class to change it",
            ));
        }

        if spec.has_shards() && spec.shard_count() != class.spec.shard_count() {
            return Err(StoreError::invalid(
                "a durable class keeps its shards; make a new class to change them",
            ));
        }

        admit_backing(&tx, self.home, class.project, &spec, sandbox.as_ref())?;
        // When a durable stops, how long a request waits, and how much it
        // may store apply at once; a change to what it runs makes a new
        // revision.
        let mut runs = spec.clone();
        runs.idle_ms = class.spec.idle_ms;
        runs.idle = class.spec.idle;
        runs.ready_timeout_ms = class.spec.ready_timeout_ms;
        runs.storage_mib = class.spec.storage_mib;
        if runs != class.spec || sandbox != class.sandbox {
            class.revision += 1;
        }

        class.spec = spec;
        class.sandbox = sandbox;
        update_class(&tx, &class)?;
        if let Some(claim) = &class.spec.volume {
            for durable in records::list::<Durable>(&tx, LIST_DURABLES, [class.id])? {
                if let Some(volume) = durable.volume {
                    let volume = volumes::find(&tx, volume)?;
                    growth::grow(&tx, self.home, volume, claim.size_mib, now)?;
                }
            }
        }

        let receipt = Receipt {
            class: class.id,
            input,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Durable,
            request,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(class)
    }

    // Removes a class that holds no sandboxes; `durable rm` removes those.
    pub fn remove_durable_class(
        &mut self,
        target: impl Into<Target<DurableClassId>>,
    ) -> Result<DurableClass> {
        let tx = self.connection.write()?;
        let mut class: DurableClass = named::find_named(&tx, self.scope, target)?;
        if class.state == ClassState::Removed {
            return Ok(class);
        }

        let live = records::count(&tx, COUNT_DURABLES, [class.id])?;
        if live > 0 {
            return Err(StoreError::conflict(format!(
                "durable class {} still holds {live} sandboxes; remove them first",
                class.spec.name
            )));
        }

        class.state = ClassState::Removed;
        update_class(&tx, &class)?;
        if class.spec.has_shards() {
            shards::delete(&tx, class.id)?;
        }

        measures::forget(&tx, &class.id.to_string())?;
        tx.commit()?;
        Ok(class)
    }

    pub fn list_durables(&self, class: impl Into<Target<DurableClassId>>) -> Result<Vec<Durable>> {
        let tx = self.connection.snapshot()?;
        let class: DurableClass = named::find_named(&tx, self.scope, class)?;
        with_sandboxes(&class)?;
        records::list(&tx, LIST_DURABLES, [class.id])
    }

    pub fn inspect_durable(
        &self,
        class: impl Into<Target<DurableClassId>>,
        key: &str,
    ) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let class: DurableClass = named::find_named(&tx, self.scope, class)?;
        with_sandboxes(&class)?;
        inspect(&tx, find_by_key(&tx, &class, key)?)
    }

    // Keeps the sandbox for `key` up for the class's idle time from now,
    // creating it on first use, and takes the first step toward running it.
    // `candidates` is as for `advance_durables`.
    pub fn activate_durable(
        &mut self,
        class: impl Into<Target<DurableClassId>>,
        key: &str,
        now: UnixMillis,
        candidates: &[Candidate],
    ) -> Result<Inspection> {
        let tx = self.connection.write()?;
        let record: DurableClass = named::find_named(&tx, self.scope, class)?;
        if record.state != ClassState::Active {
            return Err(StoreError::conflict("the durable class is removed"));
        }

        with_sandboxes(&record)?;
        let project = projects::find(&tx, record.project)?;
        quota::check_removal(&project)?;
        if project.suspension.is_some() {
            return Err(StoreError::conflict(format!(
                "project {} is suspended",
                project.name
            )));
        }

        let existing: Option<Durable> = records::get(&tx, DURABLE_BY_KEY, params![record.id, key])?;
        let mut durable = if let Some(durable) = existing {
            durable
        } else {
            let instance_name = durable::instance_name(&record.spec.name, key)?;
            records::ensure_capacity(
                &tx,
                COUNT_DURABLES,
                [record.id],
                MAX_DURABLES_PER_CLASS,
                || StoreError::quota_exceeded("the durable class holds its maximum of sandboxes"),
            )?;
            // Another key's hash or an instance of the project's own may
            // hold the name; the sandbox would then adopt an instance that
            // is not its own.
            let taken = records::exists(
                &tx,
                INSTANCE_NAME_TAKEN,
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
                // Past every generation of a removed key of the same name,
                // whose storage the replicas still fence by it.
                generation: record.last_generation,
                since: record.last_generation + 1,
                cycle: 0,
                volume: None,
                instance: None,
                abandoned: Vec::new(),
                checkpoint: None,
                checkpoint_error: None,
                state: State::Creating,
                replace: false,
                active_until: now,
                stored_bytes: None,
                alarm_at: None,
                blocked: None,
                created_at: now,
            };
            insert(&tx, &durable, now)?;
            durable
        };
        if durable.state == State::Removing {
            return Err(StoreError::conflict("the durable sandbox is being removed"));
        }

        durable.active_until = durable.active_until.max(now.after(record.spec.idle_ms()));
        update(&tx, &durable, now)?;
        tx.commit()?;
        // A gone worker is left to the periodic pass, which knows the
        // contacts.
        let pass = Pass {
            now,
            candidates,
            contacts: &[],
        };
        self.advance_durable(durable.id, &pass)?;
        let tx = self.connection.snapshot()?;
        inspect(&tx, find(&tx, durable.id)?)
    }

    // Replaces the sandbox's instance when it next starts; a running one
    // stops now.
    pub fn restart_durable(
        &mut self,
        class: impl Into<Target<DurableClassId>>,
        key: &str,
        now: UnixMillis,
    ) -> Result<Durable> {
        self.change_durable(class, key, now, |durable| {
            durable.replace = true;
            if durable.state == State::Running {
                durable.state = State::Stopping;
            }
        })
    }

    // Removes the sandbox's instance and volume; the key starts fresh after.
    pub fn remove_durable(
        &mut self,
        class: impl Into<Target<DurableClassId>>,
        key: &str,
        now: UnixMillis,
    ) -> Result<Durable> {
        self.change_durable(class, key, now, |durable| {
            if durable.state != State::Removed {
                durable.state = State::Removing;
            }
        })
    }

    pub(crate) fn remove_durable_by_id(
        &mut self,
        id: DurableId,
        now: UnixMillis,
    ) -> Result<Durable> {
        let tx = self.connection.write()?;
        let mut durable = find(&tx, id)?;
        if durable.state != State::Removed {
            durable.state = State::Removing;
            update(&tx, &durable, now)?;
        }

        tx.commit()?;
        Ok(durable)
    }

    fn change_durable(
        &mut self,
        class: impl Into<Target<DurableClassId>>,
        key: &str,
        now: UnixMillis,
        change: impl FnOnce(&mut Durable),
    ) -> Result<Durable> {
        let tx = self.connection.write()?;
        let record: DurableClass = named::find_named(&tx, self.scope, class)?;
        with_sandboxes(&record)?;
        let mut durable = find_by_key(&tx, &record, key)?;
        change(&mut durable);
        update(&tx, &durable, now)?;
        tx.commit()?;
        Ok(durable)
    }

    // Takes the next step for every sandbox that has one: starting, stopping
    // an idle one, replacing an outdated one, starting one whose worker is
    // gone elsewhere, and removing. Each runs in its project, as a request of
    // that project would. A new sandbox's volume is placed on one of
    // `candidates`, and `contacts` say how long each worker has been silent.
    pub fn advance_durables(
        &mut self,
        now: UnixMillis,
        candidates: &[Candidate],
        contacts: &[WorkerContact],
    ) -> Result<()> {
        let pending: Vec<DurableId> =
            records::values(&self.connection, LIST_PENDING_DURABLES, [now])?;
        let pass = Pass {
            now,
            candidates,
            contacts,
        };
        for id in pending {
            let durable = find(&self.connection, id)?;
            self.in_scope(Scope::Project(durable.project), |store| {
                store.advance_durable(id, &pass)
            })?;
        }
        Ok(())
    }

    fn advance_durable(&mut self, id: DurableId, pass: &Pass<'_>) -> Result<()> {
        let before = find(&self.connection, id)?;
        let class: DurableClass = named::find_id(&self.connection, &before.class)?;
        let mut durable = before.clone();
        let blocked = match self.advance(&mut durable, &class, pass) {
            Ok(waiting) => waiting,
            Err(error) => Some(error.report().to_string()),
        };
        durable.blocked = blocked;
        if durable != before {
            let tx = self.connection.write()?;
            // A report may have moved the idle time or the alarm while this
            // step ran.
            let current = find(&tx, id)?;
            durable.active_until = current.active_until.max(durable.active_until);
            if current.alarm_at != before.alarm_at {
                durable.alarm_at = current.alarm_at;
            }

            durable.stored_bytes = current.stored_bytes;

            if current.state == State::Removing && durable.state != State::Removed {
                durable.state = State::Removing;
            }

            let mut class: DurableClass = named::find_id(&tx, &durable.class)?;
            if durable.generation > class.last_generation {
                class.last_generation = durable.generation;
                update_class(&tx, &class)?;
            }

            update(&tx, &durable, pass.now)?;
            tx.commit()?;
        }
        Ok(())
    }

    // One step of the sandbox's life; returns what it waits for, if anything.
    fn advance(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        pass: &Pass<'_>,
    ) -> Result<Option<String>> {
        let now = pass.now;
        // Nothing starts or stops the instance until it has moved.
        if let Some(moving) = durable.instance
            && relocations::under_way(&self.connection, moving)?.is_some()
        {
            return Ok(Some("its instance is moving to another worker".to_owned()));
        }

        self.sweep_abandoned(durable, now)?;
        let instance = current_instance(&self.connection, durable)?;
        match (&instance, durable.instance) {
            (Some(current), previous) if previous != Some(current.id) => {
                durable.instance = Some(current.id);
                // Past those that the replicas saw before a restore, too.
                durable.generation = durable.generation.max(class.last_generation) + 1;
            }
            (None, Some(_)) => durable.instance = None,
            _ => {}
        }

        // A move or a restore after a lost worker brings the volume under a new
        // ID.
        if let Some(mount) = instance
            .as_ref()
            .and_then(|current| current.spec.mounts.first())
        {
            durable.volume = Some(mount.volume);
        }

        self.settle_checkpoint(durable, instance.as_ref(), now)?;
        // A stopped sandbox starts for its alarm, and forgets it: its
        // storage holds the truth, which its worker reports again.
        if durable.state == State::Stopped && durable.alarm_at.is_some_and(|at| at <= now) {
            durable.alarm_at = None;
            durable.active_until = durable.active_until.max(now.after(class.spec.idle_ms()));
        }

        // On a host that goes down nothing waits for its idle time.
        let leaving = match &instance {
            Some(current) => leaving::get(&self.connection, current.worker)?.is_some(),
            None => false,
        };
        let idle = leaving || now >= durable.active_until;
        if let Some(current) = &instance
            && let Some(waiting) = self.fail_over(durable, class, current, idle, pass)?
        {
            return Ok(Some(waiting));
        }

        // The idle time counts from when the sandbox is ready, so a slow boot
        // does not stop it under the request that waits for it.
        let ready_until = now.after(class.spec.idle_ms());
        match durable.state {
            State::Creating => self.create(durable, class, instance.as_ref(), pass),
            // No request still waits for a sandbox that is not ready this
            // long after its idle time.
            State::Starting
                if let Some(current) = &instance
                    && now >= durable.active_until.after(class.spec.ready_timeout_ms) =>
            {
                durable.state = State::Stopping;
                self.stop(durable, current, now)?;
                Ok(None)
            }
            State::Starting => self.start(durable, instance.as_ref(), ready_until, now),
            State::Running => {
                match &instance {
                    None => durable.state = State::Stopped,
                    Some(current) if idle => {
                        durable.state = State::Stopping;
                        self.idle_stop(durable, class, current, now)?;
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
                        self.stop(durable, current, now)?;
                        if current.observed.ended() {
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
                    self.stop(durable, current, now)?;
                }
                Ok(None)
            }
            State::Stopped => self.wake(durable, class, instance.as_ref(), ready_until, pass),
            State::Removing => self.dismantle(durable, instance.as_ref(), now),
            State::Removed => Ok(None),
        }
    }

    fn create(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        instance: Option<&Instance>,
        pass: &Pass<'_>,
    ) -> Result<Option<String>> {
        if instance.is_some() {
            durable.state = State::Starting;
            return Ok(None);
        }

        let Pass {
            now, candidates, ..
        } = *pass;
        if let Some(spec) = &class.spec.volume {
            let volume = if let Some(volume) = durable.volume {
                self.find_volume(volume)?
            } else {
                let worker = self.place_durable(durable, class, spec.size_mib, candidates, now)?;
                let volume = spec.volume(durable.instance_name.clone(), sandbox(class)?.runtime);
                let input = VolumeInput {
                    spec: Valid::create(volume)?,
                    backup: None,
                    backups: spec.backups.clone().map(Valid::create).transpose()?,
                    owner: None,
                };
                let created = self.create_volume(step(durable, "volume"), input, worker, now)?;
                durable.volume = Some(created.id);
                created
            };
            if volume.state != volume::State::Ready {
                return Ok(Some(format!("its volume is {}", volume.state)));
            }
        }

        let (run, spec) = self.sandbox_spec(durable, class)?;
        let source = RunSource::Resolved {
            spec: Box::new(spec),
        };
        self.begin_run(run_request(durable), run, source, now)?;
        durable.revision = class.revision;
        durable.replace = false;
        durable.state = State::Starting;
        Ok(None)
    }

    // The worker for a new sandbox's volume, where the sandbox then runs. A
    // volume that an earlier try made keeps its worker.
    fn place_durable(
        &self,
        durable: &Durable,
        class: &DurableClass,
        size_mib: u64,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<NodeId> {
        let tx = self.connection.snapshot()?;
        let allowed = policy::placement(&tx, durable.project, candidates, None)?;
        placement::select_with_volumes(
            &tx,
            durable.project,
            NewVolumes {
                size_mib,
                siblings: None,
            },
            sandbox(class)?,
            allowed,
            now,
        )
    }

    fn start(
        &mut self,
        durable: &mut Durable,
        instance: Option<&Instance>,
        ready_until: UnixMillis,
        now: UnixMillis,
    ) -> Result<Option<String>> {
        let Some(current) = instance else {
            return Ok(
                if let Some(intent) = self.get_run_intent(run_request(durable))? {
                    match intent.state {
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
                    }
                } else {
                    durable.state = State::Creating;
                    None
                },
            );
        };
        if current.desired != DesiredState::Running {
            if !self.restart_ready(current)? {
                return Ok(Some("waiting for its last attempt to end".to_owned()));
            }

            let request = cycle_step(durable, "start");
            self.service_request(current.id, request, OperationKind::Start, now)?;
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
        now: UnixMillis,
    ) -> Result<()> {
        if class.spec.idle == Idle::Checkpoint && durable.checkpoint.is_none() {
            let request = cycle_step(durable, "checkpoint");
            match self.create_idle_checkpoint(request, instance, now) {
                Ok(record) => {
                    durable.checkpoint = Some(record.id);
                    durable.checkpoint_error = None;
                }
                Err(error) => durable.checkpoint_error = Some(error.report().to_string()),
            }
        }
        self.stop(durable, instance, now)
    }

    // Follows the idle checkpoint: forgets one that failed or is gone, and
    // discards one the instance no longer resumes from, because it was
    // restored, it ran again, or a move replaced it.
    fn settle_checkpoint(
        &mut self,
        durable: &mut Durable,
        instance: Option<&Instance>,
        now: UnixMillis,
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

                self.discard_checkpoint(durable, &record, now)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn discard_checkpoint(
        &mut self,
        durable: &Durable,
        record: &Checkpoint,
        now: UnixMillis,
    ) -> Result<()> {
        if matches!(record.state, checkpoint::State::Ready) {
            let request = step(durable, &format!("checkpoint/{}/remove", record.id));
            self.remove_checkpoint(record.id, request, now)?;
        }
        Ok(())
    }

    fn stop(&mut self, durable: &Durable, instance: &Instance, now: UnixMillis) -> Result<()> {
        if instance.desired == DesiredState::Running {
            let request = cycle_step(durable, "stop");
            self.service_request(instance.id, request, OperationKind::Stop, now)?;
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
        pass: &Pass<'_>,
    ) -> Result<Option<String>> {
        let now = pass.now;
        let Some(current) = instance else {
            durable.state = State::Creating;
            return self.create(durable, class, None, pass);
        };
        if let Some(id) = durable.checkpoint {
            let record = self.find_checkpoint(id)?;
            if !matches!(record.state, checkpoint::State::Ready) {
                return Ok(Some("its idle checkpoint is not ready".to_owned()));
            }

            // An outdated instance is replaced instead of resumed.
            if outdated(durable, class) {
                self.discard_checkpoint(durable, &record, now)?;
                return Ok(Some("discarding its idle checkpoint".to_owned()));
            }

            if !self.restart_ready(current)? {
                return Ok(Some("waiting for its last attempt to end".to_owned()));
            }

            durable.cycle += 1;
            let request = cycle_step(durable, "restore");
            return match self.restore_idle_checkpoint(id, request, now) {
                Ok(_) => {
                    durable.state = State::Starting;
                    Ok(None)
                }
                Err(error) => {
                    durable.checkpoint_error = Some(error.report().to_string());
                    self.discard_checkpoint(durable, &record, now)?;
                    Ok(Some("discarding its idle checkpoint".to_owned()))
                }
            };
        }

        if outdated(durable, class) {
            if current.desired != DesiredState::Absent {
                let request = generation_step(durable, "replace");
                self.service_request(current.id, request, OperationKind::Remove, now)?;
            }
            return Ok(Some("replacing its instance".to_owned()));
        }

        durable.cycle += 1;
        durable.state = State::Starting;
        self.start(durable, Some(current), ready_until, now)
    }

    // Removes the instance, then the volume, then the sandbox.
    fn dismantle(
        &mut self,
        durable: &mut Durable,
        instance: Option<&Instance>,
        now: UnixMillis,
    ) -> Result<Option<String>> {
        if let Some(id) = durable.checkpoint {
            let record = self.find_checkpoint(id)?;
            self.discard_checkpoint(durable, &record, now)?;
            return Ok(Some("discarding its idle checkpoint".to_owned()));
        }

        if let Some(current) = instance {
            if current.desired != DesiredState::Absent {
                let stopped = current.desired == DesiredState::Stopped || current.observed.ended();
                let (action, label) = if stopped {
                    (OperationKind::Remove, "remove")
                } else {
                    (OperationKind::Stop, "remove-stop")
                };
                let request = generation_step(durable, label);
                self.service_request(current.id, request, action, now)?;
            }
            return Ok(Some("removing its instance".to_owned()));
        }

        if let Some(intent) = self.get_run_intent(run_request(durable))?
            && matches!(intent.state, RunState::Pending { .. })
        {
            self.cancel_run(intent.request_id, now)?;
            return Ok(Some("cancelling its run".to_owned()));
        }

        if let Some(volume) = durable.volume {
            match self.find_volume(volume) {
                Ok(found) if found.state == volume::State::Removed => {}
                Ok(_) => {
                    self.remove_volume(volume, step(durable, "volume/remove"), now)?;
                    return Ok(Some("removing its volume".to_owned()));
                }
                Err(error) if error.is_not_found() => {}
                Err(error) => return Err(error),
            }
        }

        durable.state = State::Removed;
        Ok(None)
    }

    // The run and the instance spec of the sandbox's next instance: the
    // class's sandbox under the key's name, with its volume, and the class
    // and key in its environment.
    fn sandbox_spec(
        &self,
        durable: &Durable,
        class: &DurableClass,
    ) -> Result<(RunSpec, InstanceSpec)> {
        let run = class
            .spec
            .run(durable.instance_name.clone(), durable.volume)?;
        let mut spec = sandbox(class)?.clone();
        spec.name = run.name.clone();
        spec.mounts = self.resolve_mounts(run.launch.runtime, &run.launch.mounts)?;
        spec.environment.insert(
            DURABLE_CLASS_VARIABLE.to_owned(),
            class.spec.name.to_string(),
        );
        spec.environment
            .insert(DURABLE_KEY_VARIABLE.to_owned(), durable.key.clone());
        Ok((run, spec))
    }

    // Starts on another worker the sandbox of a class with storage and no
    // volume whose worker has been silent past its lease and a margin: its
    // storage is on the replicas, and the new instance's generation fences
    // the old one's commits. One that nothing waits for only stops, and
    // starts elsewhere at its next request. Answers what it waits for.
    fn fail_over(
        &mut self,
        durable: &mut Durable,
        class: &DurableClass,
        instance: &Instance,
        idle: bool,
        pass: &Pass<'_>,
    ) -> Result<Option<String>> {
        if !class.spec.has_shards()
            || class.spec.volume.is_some()
            || matches!(
                durable.state,
                State::Creating | State::Removing | State::Removed
            )
            || instance.replaced_by.is_some()
            || !gone(&self.connection, pass.contacts, instance.worker)?
        {
            return Ok(None);
        }

        if idle && durable.state != State::Starting {
            durable.state = State::Stopped;
            return Ok(Some(format!(
                "its worker {} is gone; it starts on another worker at its next request",
                instance.worker
            )));
        }

        // The old instance stops whenever its worker comes back, and is
        // removed then.
        if instance.desired == DesiredState::Running {
            self.service_request(
                instance.id,
                generation_step(durable, "abandon"),
                OperationKind::Stop,
                pass.now,
            )?;
        }

        if !durable.abandoned.contains(&instance.id) {
            durable.abandoned.push(instance.id);
        }

        // The candidates are the workers in contact, which the gone one
        // isn't.
        let (_, spec) = self.sandbox_spec(durable, class)?;
        let new = NewInstance::new(generation_step(durable, "failover"), spec, pass.now)
            .replaces(instance.id)
            .scheduled(pass.candidates);
        self.create_instance(new)?;
        let tx = self.connection.write()?;
        events::noted(
            &tx,
            &*durable,
            Detail::FailedOver {
                worker: instance.worker,
                instance: instance.id,
            },
            pass.now,
        )?;
        tx.commit()?;
        durable.revision = class.revision;
        durable.replace = false;
        durable.state = State::Starting;
        Ok(Some(format!(
            "starting on another worker after its worker {} was lost",
            instance.worker
        )))
    }

    // Removes the instances the sandbox left on a gone worker once they
    // stopped, and forgets those that are gone.
    fn sweep_abandoned(&mut self, durable: &mut Durable, now: UnixMillis) -> Result<()> {
        let mut kept = Vec::new();
        for id in mem::take(&mut durable.abandoned) {
            let Some(instance) = named::get_id::<Instance>(&self.connection, &id)? else {
                continue;
            };
            if instance.observed == ObservedState::Removed {
                continue;
            }

            if instance.observed.ended() && instance.desired != DesiredState::Absent {
                self.service_request(
                    id,
                    step(durable, &format!("abandoned/{id}")),
                    OperationKind::Remove,
                    now,
                )?;
            }

            kept.push(id);
        }

        durable.abandoned = kept;
        Ok(())
    }

    // The sandbox of `key` when it is up for a while yet, without a write;
    // otherwise activated as `activate_durable` does. Requests then reach it
    // through its worker, which reports them to keep it up.
    pub fn reach_durable(
        &mut self,
        class: impl Into<Target<DurableClassId>>,
        key: &str,
        now: UnixMillis,
        candidates: &[Candidate],
    ) -> Result<Inspection> {
        let record = self.find_durable_class(class)?;
        with_sandboxes(&record)?;
        // A used-up budget on a durable meter refuses requests to sandboxes.
        let terms = projects::terms(&self.connection, record.project)?;
        quota::check_budgets(&self.connection, &terms, |measure| {
            measure.drawn_by_durables(false)
        })?;
        if let Some(durable) =
            records::get::<Durable>(&self.connection, DURABLE_BY_KEY, params![record.id, key])?
            && durable.active_until > now.after(REACH_MARGIN_MS)
        {
            let inspection = inspect(&self.connection, durable)?;
            let current = inspection.instance.as_ref().map(|instance| instance.id);
            if inspection.ready() && current == inspection.durable.instance {
                return Ok(inspection);
            }
        }
        self.activate_durable(record.id, key, now, candidates)
    }

    // Takes a worker's report of the requests that reached its sandboxes and
    // the alarms their storage holds, in one write: each sandbox that had a
    // request or an open connection stays up for its class's idle time from
    // now. A report about a sandbox that isn't the key's current one, or not
    // on that worker, changes nothing.
    pub fn report_durable_activity(
        &mut self,
        node: NodeId,
        activity: &[Activity],
        alarms: &[KeyAlarm],
        now: UnixMillis,
    ) -> Result<()> {
        if activity.is_empty() && alarms.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        let current = |class: DurableClassId, key: &str, generation: u64| -> Result<_> {
            let Some(durable) = records::get::<Durable>(&tx, DURABLE_BY_KEY, params![class, key])?
            else {
                return Ok(None);
            };
            let Some(instance) = current_instance(&tx, &durable)? else {
                return Ok(None);
            };
            let here = durable.instance == Some(instance.id) && instance.worker == node;
            Ok((here && durable.generation == generation).then_some(durable))
        };
        let mut changed: Vec<Durable> = Vec::new();
        for seen in activity {
            let Some(mut durable) = current(seen.class, &seen.key, seen.generation)? else {
                continue;
            };
            let class: DurableClass = named::find_id(&tx, &durable.class)?;
            durable.active_until = durable.active_until.max(now.after(class.spec.idle_ms()));
            changed.push(durable);
        }

        for alarm in alarms {
            let found = changed
                .iter()
                .position(|durable| durable.class == alarm.class && durable.key == alarm.key);
            let mut durable = match found {
                Some(index) => changed.swap_remove(index),
                None => match current(alarm.class, &alarm.key, alarm.generation)? {
                    Some(durable) => durable,
                    None => continue,
                },
            };
            durable.alarm_at = alarm.due_at;
            changed.push(durable);
        }

        for durable in &changed {
            update(&tx, durable, now)?;
        }

        tx.commit()
    }

    // Whether a worker's routes may come to name durable shards or
    // sandboxes, so that a change to them answers its poll.
    pub fn has_durable_routes(&self) -> Result<bool> {
        Ok(storage_class_exists(&self.connection)?
            || records::exists(&self.connection, DURABLE_EXISTS, [])?)
    }
}

// The live classes with storage of the projects in `scope`, each with its
// shards, for the metrics.
pub(crate) fn measured(
    connection: &Connection,
    scope: Scope,
) -> Result<Vec<(DurableClass, Vec<Shard>)>> {
    let mut measured = Vec::new();
    for class in records::list::<DurableClass>(connection, LIST_DURABLE_CLASSES, [scope.glob()])? {
        if class.spec.has_shards() {
            let shards = shards::of_class(connection, class.id)?;
            measured.push((class, shards));
        }
    }
    Ok(measured)
}

// Notes what the databases of durable sandboxes hold, as their workers
// reported; a report about an older generation of a key changes nothing.
pub(crate) fn note_sizes(
    connection: &Connection,
    sizes: &[KeySize],
    now: UnixMillis,
) -> Result<()> {
    for size in sizes {
        let Some(mut durable) =
            records::get::<Durable>(connection, DURABLE_BY_KEY, params![size.class, size.key])?
        else {
            continue;
        };
        if durable.generation == size.generation && durable.stored_bytes != Some(size.bytes) {
            durable.stored_bytes = Some(size.bytes);
            update(connection, &durable, now)?;
        }
    }
    Ok(())
}

// The durable sandboxes whose current instance runs on `node`, each at its
// key's generation.
pub(crate) fn seats(connection: &Connection, node: NodeId) -> Result<Vec<Seat>> {
    let mut seats = Vec::new();
    for durable in records::list::<Durable>(connection, LIST_DURABLES_ON_WORKER, [node])? {
        let Some(instance) = durable.instance else {
            continue;
        };
        let class: DurableClass = named::find_id(connection, &durable.class)?;
        let Some(port) = class.spec.port else {
            continue;
        };
        seats.push(Seat {
            class: class.id,
            project: durable.project,
            key: durable.key.clone(),
            instance,
            generation: durable.generation,
            since: durable.since,
            port,
            serial: class.spec.serial,
            shard: class
                .spec
                .has_shards()
                .then(|| durable::shard_of(&durable.key, class.spec.shard_count())),
            clients: shards::clients(connection, &class)?,
            limits: projects::terms(connection, durable.project)?.durable_limits(),
        });
    }
    Ok(seats)
}

fn admit_sandbox(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &ClassSpec,
    sandbox: &InstanceSpec,
) -> Result<()> {
    if spec.idle == Idle::Checkpoint && !sandbox.runtime.saves() {
        return Err(StoreError::invalid(
            "idle checkpoints require the firecracker or the gvisor runtime",
        ));
    }

    policy::check(connection, home, project, sandbox)
}

// The class of the project, named in a script's `[durables]`, which a script
// must back.
pub(crate) fn bound_class(
    connection: &Connection,
    project: ProjectId,
    script: &Name,
    class: &Name,
) -> Result<DurableClass> {
    let found: DurableClass = named::get_in(connection, project, class)?
        .ok_or_else(|| StoreError::missing(Resource::DurableClass, class))?;
    if !found.spec.is_script() {
        return Err(StoreError::invalid(format!(
            "durable class {class} runs sandboxes; script {script} can bind only classes backed by scripts"
        )));
    }
    Ok(found)
}

// The name of a live class of the project that `script` backs, if any.
pub(crate) fn backed_by(
    connection: &Connection,
    project: ProjectId,
    script: &Name,
) -> Result<Option<Name>> {
    records::value(connection, CLASS_BACKED_BY, params![project, script])
}

// Whether the instance serves a durable sandbox.
pub(crate) fn holds(connection: &Connection, instance: &Instance) -> Result<bool> {
    records::exists(
        connection,
        HOLDS_INSTANCE,
        params![instance.project, instance.spec.name],
    )
}

fn inspect(connection: &Connection, durable: Durable) -> Result<Inspection> {
    let instance = current_instance(connection, &durable)?;
    Ok(Inspection { durable, instance })
}

// The live instance that holds the sandbox's name.
fn current_instance(connection: &Connection, durable: &Durable) -> Result<Option<Instance>> {
    records::get(
        connection,
        INSTANCE_BY_NAME,
        params![durable.project, durable.instance_name],
    )
}

#[cfg(test)]
mod tests;
