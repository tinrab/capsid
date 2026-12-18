use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport, diagnostic, len_u64, sync::lock};
use capsid_model::{
    DURABLE_KEY, DurableClassId,
    durable::{ObjectState, StoredState, shard_of},
    event,
    job::schedule::Schedule,
    script::{
        Claimed, CronClaim, EventClaim, EventLease, HostClass, HostScript, HostView, LoadedVersion,
        OwnedShard, Validation,
    },
    time::UnixMillis,
};
use capsid_protocol::{
    ContentDigest,
    durable::{AlarmQuery, ObjectQuery, StoredAlarm, alarms_path, object_state_path},
};
use hyper::StatusCode;
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time,
};

use crate::{
    alarms::{AlarmSchedule, Due, Note, Ran, now_ms},
    error::{Error, Result},
    executor::{Job, Pool, Shard, stopped},
    guest::Guest,
    invocation::{
        Address, AlarmRun, Answer, Call, Event, Failure, HttpRequest, HttpResponse, ObjectEvent,
        ObjectName, Record, SocketEvent, failure,
    },
    sockets::{CLOSE_RESTART, Described, Sockets},
};

// How often the host reads the project's scripts.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

// How often the host reports what its invocations used.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

// How long a host that doesn't deliver a script's events waits to ask again.
const DELIVERY_POLL: Duration = Duration::from_secs(5);

// The longest one read waits for new events; well inside the lease, which
// each read renews.
const EVENT_WAIT_MS: u64 = 10_000;

// A handler that throws gets its event this many times before the host skips
// it, so one bad event does not stop every later one.
const EVENT_ATTEMPTS: u32 = 5;

const EVENT_RETRY: Duration = Duration::from_secs(1);

// The project's scripts as this host last read them, and the versions it
// loaded.
pub(crate) struct Catalog {
    guest: Arc<Guest>,

    pub(crate) pool: Pool,

    scripts: Mutex<Arc<Vec<HostScript>>>,

    // The durable classes the project's scripts back, with the shards this
    // host owns.
    classes: Mutex<Arc<Vec<HostClass>>>,

    // Why a used-up budget refuses invocations, while one does.
    refused: Mutex<Option<String>>,

    // The same for events of objects, which budgets on durable meters also
    // refuse.
    refused_durables: Mutex<Option<String>>,

    versions: Mutex<HashMap<ContentDigest, Arc<LoadedVersion>>>,

    // Versions this host is loading to validate.
    validating: Mutex<HashSet<ContentDigest>>,

    // The last slot this host tried to claim, by script and cron.
    claims: Mutex<HashMap<(String, usize), UnixMillis>>,

    // The scripts whose events this host tries to deliver.
    delivering: Mutex<HashSet<String>>,

    // Wakes the refresh loop early, after this host reported a version.
    changed: Notify,

    pub(crate) sockets: Arc<Sockets>,

    // When the alarms of the objects of this host's shards run.
    schedule: Mutex<AlarmSchedule>,

    // Wakes the alarm loop after the schedule changed outside it.
    scheduled: Notify,

    // Where runs of alarms report what they came to.
    notes: mpsc::UnboundedSender<Note>,

    // The generation at which this host read each owned shard's alarms from
    // the worker, and the shards it is reading.
    listed: Mutex<HashMap<(DurableClassId, u16), u64>>,

    listing: Mutex<HashSet<(DurableClassId, u16)>>,
}

// A script that a request reaches, by route or by name.
pub(crate) struct Target {
    pub(crate) name: String,

    pub(crate) active: Option<ContentDigest>,
}

impl From<&HostScript> for Target {
    fn from(script: &HostScript) -> Self {
        Self {
            name: script.name.to_string(),
            active: script.active.clone(),
        }
    }
}

impl Catalog {
    pub(crate) fn create(
        pool: Pool,
        guest: Arc<Guest>,
        sockets: Arc<Sockets>,
        notes: mpsc::UnboundedSender<Note>,
    ) -> Self {
        Self {
            guest,
            pool,
            scripts: Mutex::new(Arc::new(Vec::new())),
            classes: Mutex::new(Arc::new(Vec::new())),
            refused: Mutex::new(None),
            refused_durables: Mutex::new(None),
            versions: Mutex::new(HashMap::new()),
            validating: Mutex::new(HashSet::new()),
            claims: Mutex::new(HashMap::new()),
            delivering: Mutex::new(HashSet::new()),
            changed: Notify::new(),
            sockets,
            schedule: Mutex::new(AlarmSchedule::default()),
            scheduled: Notify::new(),
            notes,
            listed: Mutex::new(HashMap::new()),
            listing: Mutex::new(HashSet::new()),
        }
    }

    fn scripts(&self) -> Arc<Vec<HostScript>> {
        Arc::clone(&lock(&self.scripts))
    }

    pub(crate) fn refused(&self) -> Option<String> {
        lock(&self.refused).clone()
    }

    pub(crate) fn named(&self, name: &str) -> Option<Target> {
        self.scripts()
            .iter()
            .find(|script| script.name.as_str() == name)
            .map(Target::from)
    }

    // A version's modules and env, read through the guest API on first use.
    pub(crate) async fn version(&self, id: ContentDigest) -> Result<Arc<LoadedVersion>> {
        if let Some(version) = lock(&self.versions).get(&id) {
            return Ok(Arc::clone(version));
        }

        let loaded: LoadedVersion = self.guest.get(&format!("/script-versions/{id}")).await?;
        if loaded.id != id {
            return Err(Error::invalid("the guest API returned another version"));
        }

        let loaded = Arc::new(loaded);
        lock(&self.versions).insert(id, Arc::clone(&loaded));
        Ok(loaded)
    }

    // A version the tests give the catalog instead of the guest API.
    #[cfg(test)]
    pub(crate) fn preload(&self, version: Arc<LoadedVersion>) {
        lock(&self.versions).insert(version.id.clone(), version);
    }

    // Reads the project's scripts every second, loads new versions to
    // validate them, and runs the crons whose slot came.
    pub(crate) async fn refresh(self: Arc<Self>) {
        let mut interval = time::interval(REFRESH_INTERVAL);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = self.changed.notified() => {}
            }
            self.sockets.sweep(Instant::now());
            match self.guest.get::<HostView>("/scripts").await {
                Ok(view) => {
                    self.update(view);
                    self.validate();
                    self.schedule();
                    self.deliver();
                    self.list_alarms();
                }
                Err(error) => diagnostic::warning!(
                    "capsid-isolate: reading the scripts failed: {}",
                    error.report()
                ),
            }
        }
    }

    // Takes what the controller says this host serves.
    pub(crate) fn update(&self, view: HostView) {
        let HostView {
            scripts,
            durables,
            refused,
            refused_durables,
        } = view;
        self.retain(&scripts);
        self.limit(&scripts);
        self.release(&durables);
        *lock(&self.scripts) = Arc::new(scripts);
        *lock(&self.classes) = Arc::new(durables);
        *lock(&self.refused) = refused;
        *lock(&self.refused_durables) = refused_durables;
    }

    // Lets go of what belongs to shards this host no longer owns: their
    // sockets close, telling clients to connect again, their open answers end
    // a little later, and their alarms become the new owner's.
    fn release(&self, classes: &[HostClass]) {
        let owned: HashSet<Shard> = classes
            .iter()
            .flat_map(|served| served.owned.iter().map(|owned| (served.id, owned.index)))
            .collect();
        self.sockets.close_shards(
            |class, shard| owned.contains(&(class, shard)),
            CLOSE_RESTART,
            "the durable moved to another script host",
        );
        self.pool.keep(owned);
        lock(&self.schedule).retain(|(class, key)| {
            classes.iter().any(|served| {
                served.id == *class && {
                    let shard = shard_of(key, served.shards);
                    served.owned.iter().any(|owned| owned.index == shard)
                }
            })
        });
        lock(&self.listed).retain(|(class, shard), generation| {
            classes.iter().any(|served| {
                served.id == *class
                    && served
                        .owned
                        .iter()
                        .any(|owned| owned.index == *shard && owned.generation == *generation)
            })
        });
        self.scheduled.notify_one();
    }

    // Reads, from the worker's index, the alarms of each shard this host
    // owns at a generation it hasn't read yet. A read that fails is tried
    // again at the next refresh.
    fn list_alarms(self: &Arc<Self>) {
        let classes = Arc::clone(&lock(&self.classes));
        for served in classes.iter() {
            for owned in &served.owned {
                let shard = (served.id, owned.index);
                if lock(&self.listed).get(&shard) == Some(&owned.generation)
                    || !lock(&self.listing).insert(shard)
                {
                    continue;
                }

                let catalog = Arc::clone(self);
                let query = AlarmQuery {
                    class: served.id,
                    shard: owned.index,
                    generation: owned.generation,
                };
                tokio::spawn(async move {
                    let listed = catalog
                        .guest
                        .get::<Vec<StoredAlarm>>(&alarms_path(query))
                        .await;
                    lock(&catalog.listing).remove(&shard);
                    match listed {
                        Ok(alarms) => catalog.listed(query, alarms),
                        Err(error) => diagnostic::warning!(
                            "capsid-isolate: reading the alarms of shard {} of durable class {} failed: {}",
                            query.shard,
                            query.class,
                            error.report()
                        ),
                    }
                });
            }
        }
    }

    fn listed(&self, query: AlarmQuery, alarms: Vec<StoredAlarm>) {
        let owned = lock(&self.classes).iter().any(|served| {
            served.id == query.class
                && served
                    .owned
                    .iter()
                    .any(|owned| owned.index == query.shard && owned.generation == query.generation)
        });
        if !owned {
            return;
        }

        {
            let mut schedule = lock(&self.schedule);
            for alarm in alarms {
                schedule.listed((query.class, alarm.key), alarm.due_at_ms);
            }
        }

        lock(&self.listed).insert((query.class, query.shard), query.generation);
        self.scheduled.notify_one();
    }

    // Runs the alarms of this host's objects when they are due, and takes
    // what storage and the runs report.
    pub(crate) async fn alarms(self: Arc<Self>, mut notes: mpsc::UnboundedReceiver<Note>) {
        loop {
            let next = lock(&self.schedule).next();
            let wait = next.map(|at| Duration::from_millis(at.saturating_sub(now_ms())));
            tokio::select! {
                note = notes.recv() => match note {
                    Some(Note::Set { target, at, changed }) => {
                        lock(&self.schedule).set(target, at, changed);
                    }
                    Some(Note::Ran { target, ran }) => {
                        lock(&self.schedule).ran(&target, ran, now_ms());
                    }
                    None => return,
                },
                () = self.scheduled.notified() => {}
                () = sleep_for(wait) => {}
            }
            let due = lock(&self.schedule).due(now_ms());
            for due in due {
                let catalog = Arc::clone(&self);
                tokio::spawn(async move {
                    let target = due.target.clone();
                    let ran = catalog.fire(due).await;
                    let _ = catalog.notes.send(Note::Ran { target, ran });
                });
            }
        }
    }

    // Runs one due alarm on its object.
    async fn fire(&self, due: Due) -> Ran {
        let (class, key) = &due.target;
        let Some(served) = self.class(|served| served.id == *class) else {
            return Ran::Done;
        };
        let Ok(Some(owned)) = owned(&served, key) else {
            return Ran::Done;
        };
        let event = ObjectEvent::Alarm(AlarmRun {
            retry: due.retry,
            last: due.last(),
        });
        let answer = self
            .object(
                &served,
                owned,
                key,
                event,
                Some(Duration::from_millis(served.limits.alarm_ms)),
            )
            .await;
        let ran = match answer {
            Ok(Answer::Completed | Answer::Response(_)) => Ran::Done,
            Ok(
                Answer::Failed
                | Answer::Exceeded(_)
                | Answer::TimedOut
                | Answer::Reset(_)
                | Answer::Full(_),
            ) => Ran::Failed,
            Ok(Answer::Unavailable(_) | Answer::Unloadable(_)) | Err(_) => Ran::Undelivered,
        };
        let meters = &self.pool.meters;
        match ran {
            Ran::Done => meters.alarm(served.id, owned.index, true),
            Ran::Failed => meters.alarm(served.id, owned.index, false),
            Ran::Undelivered => {}
        }
        ran
    }

    // Sends an event of one of an object's sockets to the object, when this
    // host still owns it; nothing waits for its answer but the socket's
    // next message.
    pub(crate) async fn socket_event(
        &self,
        class: DurableClassId,
        key: &str,
        id: u64,
        closed: Option<Described>,
        event: SocketEvent,
    ) {
        let Some(served) = self.class(|served| served.id == class) else {
            return;
        };
        let Ok(Some(owned)) = owned(&served, key) else {
            return;
        };
        let event = ObjectEvent::Socket { id, closed, event };
        let _ = self.object(&served, owned, key, event, None).await;
    }

    // Closes every socket, as the host stops.
    pub(crate) fn stop(&self) {
        self.sockets
            .close_all(CLOSE_RESTART, "the script host is stopping");
    }

    // Runs `job` and waits for its answer, up to the version's wall time.
    pub(crate) async fn invoke(
        &self,
        wall: Duration,
        job: impl FnOnce(oneshot::Sender<Answer>) -> Job,
    ) -> Result<Answer, Failure> {
        let (reply, answer) = oneshot::channel();
        self.pool.submit(job(reply)).map_err(|error| {
            failure(StatusCode::SERVICE_UNAVAILABLE, error.report().to_string())
        })?;
        match time::timeout(wall, answer).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(_)) => Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "the script host dropped the request",
            )),
            Err(_) => Ok(Answer::TimedOut),
        }
    }

    // The durable class that `pick` chooses.
    fn class(&self, pick: impl Fn(&HostClass) -> bool) -> Option<HostClass> {
        lock(&self.classes)
            .iter()
            .find(|served| pick(served))
            .cloned()
    }

    // The class `class` and the shard of `key` in it, when this host serves
    // the class and owns the shard.
    fn owned_shard(
        &self,
        class: DurableClassId,
        key: &str,
    ) -> Result<(HostClass, OwnedShard), Failure> {
        let served = self.class(|served| served.id == class).ok_or_else(|| {
            failure(
                StatusCode::MISDIRECTED_REQUEST,
                format!("this script host does not serve durable class {class}"),
            )
        })?;
        let owned = owned(&served, key)?.ok_or_else(|| {
            failure(
                StatusCode::MISDIRECTED_REQUEST,
                format!(
                    "durable {}/{key} is on another host: this one does not own shard {}",
                    served.name,
                    shard_of(key, served.shards)
                ),
            )
        })?;
        Ok((served, owned))
    }

    // Sends a request on the control port to the object `key` of class
    // `class`, when this host owns the key's shard: one for the object's
    // `fetch`, or, from the API, one that deletes its storage.
    pub(crate) async fn durable(
        &self,
        class: DurableClassId,
        key: &str,
        event: ObjectEvent,
    ) -> Result<Answer, Failure> {
        let (served, owned) = self.owned_shard(class, key)?;
        self.object(&served, owned, key, event, None).await
    }

    // What this host and its worker know of the object `key` of `class`,
    // without waking it, when this host owns the key's shard.
    pub(crate) async fn inspect(
        &self,
        class: DurableClassId,
        key: &str,
    ) -> Result<ObjectState, Failure> {
        let (served, owned) = self.owned_shard(class, key)?;
        let query = ObjectQuery {
            shard: owned.index,
            generation: owned.generation,
        };
        let stored: Option<StoredState> = self
            .guest
            .get(&object_state_path(class, key, query))
            .await
            .map_err(|error| failure(StatusCode::BAD_GATEWAY, error.report().to_string()))?;
        let name = ObjectName {
            class: served.name.to_string(),
            key: key.to_owned(),
        };
        let awake = match self
            .named(served.script.as_str())
            .and_then(|target| target.active)
        {
            Some(active) => {
                let version = self.version(active).await.map_err(|error| {
                    failure(StatusCode::BAD_GATEWAY, error.report().to_string())
                })?;
                let (reply, answer) = oneshot::channel();
                self.pool
                    .submit(Job::Inspect {
                        version,
                        name: name.clone(),
                        reply,
                    })
                    .map_err(|error| {
                        failure(StatusCode::SERVICE_UNAVAILABLE, error.report().to_string())
                    })?;
                answer.await.unwrap_or_default()
            }
            None => false,
        };
        let sockets = self.sockets.list(&name, None);
        let mut tags: BTreeMap<String, u64> = BTreeMap::new();
        for socket in &sockets {
            for tag in &socket.tags {
                *tags.entry(tag.clone()).or_default() += 1;
            }
        }
        Ok(ObjectState {
            class,
            key: key.to_owned(),
            shard: owned.index,
            generation: owned.generation,
            awake,
            alarm_at: stored.and_then(|stored| stored.alarm_at),
            stored,
            sockets: len_u64(sockets.len()),
            tags,
        })
    }

    // Runs an event on an object of a shard this host owns, waiting for it
    // as long as `wall`, or the script's wall time.
    async fn object(
        &self,
        served: &HostClass,
        owned: OwnedShard,
        key: &str,
        event: ObjectEvent,
        wall: Option<Duration>,
    ) -> Result<Answer, Failure> {
        let class = served.name.as_str();
        let script = served.script.as_str();
        let active = self
            .named(script)
            .and_then(|target| target.active)
            .ok_or_else(|| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("script {script} of durable class {class} has no version loaded yet"),
                )
            })?;
        let refused = lock(&self.refused_durables).clone();
        if let Some(reason) = refused {
            let durable = format!("{class}/{key}");
            Record::refused(script, &active, &reason, Some(durable)).print();
            return Err(failure(StatusCode::TOO_MANY_REQUESTS, reason));
        }

        if !matches!(event, ObjectEvent::Delete) {
            self.pool.meters.request(served.id, owned.index);
        }

        let version = self.version(active).await.map_err(|error| {
            failure(
                StatusCode::BAD_GATEWAY,
                format!("script {script} could not be loaded: {}", error.report()),
            )
        })?;
        let address = Address {
            class: served.id,
            name: ObjectName {
                class: class.to_owned(),
                key: key.to_owned(),
            },
            export: served.export.clone(),
            shard: owned.index,
            generation: owned.generation,
            storage_mib: served.storage_mib,
            idle: Duration::from_millis(served.idle_ms),
            limits: served.limits,
        };
        let wall = wall.unwrap_or_else(|| Duration::from_millis(version.limits.wall_ms));
        self.invoke(wall, |reply| Job::Durable {
            version,
            address,
            event,
            reply,
        })
        .await
    }

    // Sends a call that a script made through a binding to the object: here
    // when this host owns the key's shard, otherwise through the worker to the
    // shard's owner.
    async fn call(
        &self,
        class: &str,
        key: &str,
        request: HttpRequest,
    ) -> Result<HttpResponse, Failure> {
        let served = self
            .class(|served| served.name.as_str() == class)
            .ok_or_else(|| {
                failure(
                    StatusCode::NOT_FOUND,
                    format!("the project has no script durable class {class}"),
                )
            })?;
        let name = format!("durable {class}/{key}");
        match owned(&served, key)? {
            Some(owned) => self
                .object(&served, owned, key, ObjectEvent::Fetch(request), None)
                .await?
                .into_reply(&name),
            None => self.guest.durable(served.id, key, request).await,
        }
    }

    // Runs the calls that objects make to other objects through `env`.
    pub(crate) async fn calls(self: Arc<Self>, mut calls: mpsc::UnboundedReceiver<Call>) {
        while let Some(call) = calls.recv().await {
            let catalog = Arc::clone(&self);
            tokio::spawn(async move {
                let Call {
                    class,
                    key,
                    request,
                    mut reply,
                } = call;
                // Its caller may cancel it before it answers.
                tokio::select! {
                    answer = catalog.call(&class, &key, request) => {
                        let _ = reply.send(answer);
                    }
                    () = reply.closed() => {}
                }
            });
        }
    }

    // Sends what the host's invocations used every minute, and the same
    // report again until the controller takes it.
    pub(crate) async fn report(self: Arc<Self>) {
        let mut interval = time::interval(REPORT_INTERVAL);
        loop {
            interval.tick().await;
            let Some(report) = self.pool.meters.report(self.sockets.per_shard()) else {
                continue;
            };
            match self.guest.send("/script-meters", &report).await {
                Ok(()) => self.pool.meters.taken(report.sequence),
                Err(error) => diagnostic::warning!(
                    "capsid-isolate: reporting script meters failed: {}",
                    error.report()
                ),
            }
        }
    }

    // Forgets the versions and cron claims that no script uses any more.
    fn retain(&self, scripts: &[HostScript]) {
        let used: HashSet<ContentDigest> = scripts
            .iter()
            .flat_map(|script| script.active.iter().chain(&script.validating))
            .cloned()
            .collect();
        lock(&self.versions).retain(|id, _| used.contains(id));
        lock(&self.validating).retain(|id| used.contains(id));
        lock(&self.claims).retain(|(name, index), _| {
            scripts
                .iter()
                .any(|script| script.name.as_str() == name && *index < script.crons.len())
        });
    }

    // Gives a loaded version the limits it has now, so a lowered ceiling
    // reaches its next invocation; its isolates keep the heap they have.
    fn limit(&self, scripts: &[HostScript]) {
        let mut versions = lock(&self.versions);
        for script in scripts {
            if let (Some(id), Some(limits)) = (&script.active, script.limits)
                && let Some(version) = versions.get_mut(id)
                && version.limits != limits
            {
                let mut limited = LoadedVersion::clone(version);
                limited.limits = limits;
                *version = Arc::new(limited);
            }
        }
    }

    fn validate(self: &Arc<Self>) {
        let scripts = self.scripts();
        for id in scripts.iter().flat_map(|script| &script.validating) {
            if !lock(&self.validating).insert(id.clone()) {
                continue;
            }

            let catalog = Arc::clone(self);
            let id = id.clone();
            tokio::spawn(async move {
                if let Err(error) = catalog.load(id.clone()).await {
                    diagnostic::warning!(
                        "capsid-isolate: validating version {id} failed: {}",
                        error.report()
                    );
                    lock(&catalog.validating).remove(&id);
                }
            });
        }
    }

    // Loads a version in an isolate and reports whether it loaded.
    async fn load(&self, id: ContentDigest) -> Result<()> {
        let version = self.version(id.clone()).await?;
        let (reply, answer) = oneshot::channel();
        self.pool.submit(Job::Validate {
            version: Arc::clone(&version),
            reply,
        })?;
        let error = match answer.await {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error.report().to_string()),
            Err(_) => return Err(stopped()),
        };
        self.guest
            .send(
                &format!("/script-versions/{id}/validated"),
                &Validation { error },
            )
            .await?;
        // The version may now be active; read it now instead of a second later.
        self.changed.notify_one();
        Ok(())
    }

    // Claims each cron slot that came, and runs the scheduled handler when
    // this host's claim wins.
    fn schedule(self: &Arc<Self>) {
        // A used-up budget holds crons as it refuses requests; a slot that
        // passes meanwhile is skipped, as it is on a host that was down.
        if self.refused().is_some() {
            return;
        }

        let now = UnixMillis::now();
        for script in self.scripts().iter() {
            let Some(active) = &script.active else {
                continue;
            };
            for (index, expression) in script.crons.iter().enumerate() {
                let Some(last) = script.cron_slots.get(index) else {
                    continue;
                };
                let Ok(schedule) = Schedule::create(expression, None) else {
                    continue;
                };
                let Some(slot) = schedule.due(*last, now) else {
                    continue;
                };
                let key = (script.name.to_string(), index);
                {
                    let mut claims = lock(&self.claims);
                    if claims.get(&key).is_some_and(|claimed| *claimed >= slot) {
                        continue;
                    }

                    claims.insert(key, slot);
                }

                let catalog = Arc::clone(self);
                let name = script.name.to_string();
                let cron = expression.clone();
                let active = active.clone();
                tokio::spawn(async move {
                    if let Err(error) = catalog.run_cron(&name, active, index, cron, slot).await {
                        diagnostic::warning!(
                            "capsid-isolate: cron of script {name} failed: {}",
                            error.report()
                        );
                    }
                });
            }
        }
    }

    // Starts delivering the events of each script whose active version
    // declares some; only the host that holds a script's lease delivers.
    fn deliver(self: &Arc<Self>) {
        for script in self.scripts().iter() {
            if script.active.is_none() || script.events.is_empty() {
                continue;
            }

            let name = script.name.to_string();
            if !lock(&self.delivering).insert(name.clone()) {
                continue;
            }

            let catalog = Arc::clone(self);
            tokio::spawn(async move {
                catalog.deliver_events(&name).await;
                lock(&catalog.delivering).remove(&name);
            });
        }
    }

    // Delivers a script's events in order while it declares some: claims the
    // lease, reads past the cursor as the script, runs `event` for each, and
    // reports how far it got with the next claim.
    async fn deliver_events(&self, name: &str) {
        let mut delivered = None;
        let mut failures = 0;
        loop {
            let active = self
                .scripts()
                .iter()
                .find(|script| script.name.as_str() == name && !script.events.is_empty())
                .and_then(|script| script.active.clone());
            let Some(active) = active else {
                return;
            };
            if self.refused().is_some() {
                time::sleep(DELIVERY_POLL).await;
                continue;
            }

            let claim = EventClaim {
                delivered: delivered.take(),
            };
            let lease: EventLease = match self
                .guest
                .post(&format!("/scripts/{name}/events"), &claim)
                .await
            {
                Ok(lease) => lease,
                Err(error) => {
                    diagnostic::warning!(
                        "capsid-isolate: claiming the events of script {name} failed: {}",
                        error.report()
                    );
                    time::sleep(DELIVERY_POLL).await;
                    continue;
                }
            };
            if !lease.held {
                time::sleep(DELIVERY_POLL).await;
                continue;
            }

            let path = format!("/events?after={}&wait_ms={EVENT_WAIT_MS}", lease.after);
            let page: event::Page = match self.guest.get_as(&path, name).await {
                Ok(page) => page,
                Err(error) => {
                    diagnostic::warning!(
                        "capsid-isolate: reading the events of script {name} failed: {}",
                        error.report()
                    );
                    time::sleep(DELIVERY_POLL).await;
                    continue;
                }
            };
            let mut through = lease.after;
            let mut finished = true;
            for event in page.events {
                let sequence = event.sequence;
                if self.run_event(&active, event).await {
                    failures = 0;
                    through = sequence;
                    continue;
                }

                failures += 1;
                if failures < EVENT_ATTEMPTS {
                    finished = false;
                    time::sleep(EVENT_RETRY * failures).await;
                    break;
                }

                diagnostic::warning!(
                    "capsid-isolate: script {name} skipped event {sequence} after {EVENT_ATTEMPTS} failures"
                );
                failures = 0;
                through = sequence;
            }

            if finished {
                through = through.max(page.next);
            }
            if through > lease.after {
                delivered = Some(through);
            }
        }
    }

    // Runs the `event` handler once; whether it returned.
    async fn run_event(&self, active: &ContentDigest, event: event::Event) -> bool {
        let Ok(version) = self.version(active.clone()).await else {
            return false;
        };
        let (reply, answer) = oneshot::channel();
        let submitted = self.pool.submit(Job::Invoke {
            version,
            event: Event::Delivered(Box::new(event)),
            reply,
        });
        submitted.is_ok() && matches!(answer.await, Ok(Answer::Completed))
    }

    async fn run_cron(
        &self,
        name: &str,
        active: ContentDigest,
        index: usize,
        cron: String,
        slot: UnixMillis,
    ) -> Result<()> {
        let claim = CronClaim { cron: index, slot };
        let claimed: Claimed = self
            .guest
            .post(&format!("/scripts/{name}/crons"), &claim)
            .await?;
        if !claimed.claimed {
            return Ok(());
        }

        let version = self.version(active).await?;
        let (reply, answer) = oneshot::channel();
        self.pool.submit(Job::Invoke {
            version,
            event: Event::Scheduled { cron, slot },
            reply,
        })?;
        let _ = answer.await;
        Ok(())
    }
}

// The shard of `key` if this host owns it.
fn owned(served: &HostClass, key: &str) -> Result<Option<OwnedShard>, Failure> {
    DURABLE_KEY
        .validate(key)
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.report().to_string()))?;
    let shard = shard_of(key, served.shards);
    Ok(served
        .owned
        .iter()
        .find(|owned| owned.index == shard)
        .copied())
}

// Sleeps for `wait`, or forever without one.
async fn sleep_for(wait: Option<Duration>) {
    match wait {
        Some(wait) => time::sleep(wait).await,
        None => future::pending().await,
    }
}
