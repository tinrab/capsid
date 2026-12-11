use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{ErrorReport, diagnostic, sync::lock};
use capsid_model::{
    DURABLE_KEY, DurableClassId,
    durable::shard_of,
    job::schedule::Schedule,
    script::{
        Claimed, CronClaim, HostClass, HostScript, HostView, LoadedVersion, OwnedShard, Validation,
    },
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use hyper::StatusCode;
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time,
};

use crate::{
    error::{Error, Result},
    executor::{Job, Pool, stopped},
    guest::Guest,
    invocation::{
        Address, Answer, Call, Event, Failure, HttpRequest, HttpResponse, ObjectName, Record,
        failure,
    },
};

// How often the host reads the project's scripts.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

// How often the host reports what its invocations used.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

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

    versions: Mutex<HashMap<ContentDigest, Arc<LoadedVersion>>>,

    // Versions this host is loading to validate.
    validating: Mutex<HashSet<ContentDigest>>,

    // The last slot this host tried to claim, by script and cron.
    claims: Mutex<HashMap<(String, usize), UnixMillis>>,

    // Wakes the refresh loop early, after this host reported a version.
    changed: Notify,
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
    pub(crate) fn create(pool: Pool, guest: Arc<Guest>) -> Self {
        Self {
            guest,
            pool,
            scripts: Mutex::new(Arc::new(Vec::new())),
            classes: Mutex::new(Arc::new(Vec::new())),
            refused: Mutex::new(None),
            versions: Mutex::new(HashMap::new()),
            validating: Mutex::new(HashSet::new()),
            claims: Mutex::new(HashMap::new()),
            changed: Notify::new(),
        }
    }

    fn scripts(&self) -> Arc<Vec<HostScript>> {
        Arc::clone(&lock(&self.scripts))
    }

    pub(crate) fn refused(&self) -> Option<String> {
        lock(&self.refused).clone()
    }

    // The script whose route matches the request: a route with a host before
    // one without, then the longest path.
    pub(crate) fn route(&self, host: Option<&str>, path: &str) -> Option<Target> {
        let scripts = self.scripts();
        scripts
            .iter()
            .filter(|script| script.active.is_some())
            .flat_map(|script| {
                script
                    .routes
                    .iter()
                    .filter(|route| route.matches(host, path))
                    .map(move |route| ((route.host.is_some(), route.path.len()), script))
            })
            .max_by(|(a, left), (b, right)| a.cmp(b).then_with(|| right.name.cmp(&left.name)))
            .map(|(_, script)| Target::from(script))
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
            match self.guest.get::<HostView>("/scripts").await {
                Ok(view) => {
                    self.update(view);
                    self.validate();
                    self.schedule();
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
        } = view;
        self.retain(&scripts);
        self.limit(&scripts);
        *lock(&self.scripts) = Arc::new(scripts);
        *lock(&self.classes) = Arc::new(durables);
        *lock(&self.refused) = refused;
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

    // The project's script class that `pick` chooses.
    fn class(&self, pick: impl Fn(&HostClass) -> bool) -> Option<HostClass> {
        lock(&self.classes)
            .iter()
            .find(|served| pick(served))
            .cloned()
    }

    // Sends a request on the control port to the object `key` of class
    // `class`, when this host owns the key's shard.
    pub(crate) async fn durable(
        &self,
        class: DurableClassId,
        key: &str,
        request: HttpRequest,
    ) -> Result<Answer, Failure> {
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
        self.object(&served, owned, key, request).await
    }

    // Runs a request on an object of a shard this host owns.
    async fn object(
        &self,
        served: &HostClass,
        owned: OwnedShard,
        key: &str,
        request: HttpRequest,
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
        if let Some(reason) = self.refused() {
            Record::refused(script, &active, &reason).print();
            return Err(failure(StatusCode::TOO_MANY_REQUESTS, reason));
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
        };
        let wall = Duration::from_millis(version.limits.wall_ms);
        self.invoke(wall, |reply| Job::Durable {
            version,
            address,
            request,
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
                .object(&served, owned, key, request)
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
                    reply,
                } = call;
                let _ = reply.send(catalog.call(&class, &key, request).await);
            });
        }
    }

    // Sends what the host's invocations used every minute, and the same
    // report again until the controller takes it.
    pub(crate) async fn report(self: Arc<Self>) {
        let mut interval = time::interval(REPORT_INTERVAL);
        loop {
            interval.tick().await;
            let Some(report) = self.pool.meters.report() else {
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
