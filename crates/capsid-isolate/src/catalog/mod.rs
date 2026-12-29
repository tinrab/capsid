mod crons;
mod events;
mod kinds;
mod objects;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport, diagnostic, sync::lock};
use capsid_model::{
    script::{HostClass, HostScript, HostView, LoadedVersion, Validation},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use hyper::StatusCode;
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time,
};

use crate::{
    alarms::{AlarmSchedule, Note},
    error::{Error, Result},
    executor::{Job, Pool, Shard},
    guest::Guest,
    invocation::{Answer, Failure, Record, failure},
    sockets::{CLOSE_RESTART, Sockets},
};

// How often the host reads the project's scripts.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

// How often the host reports what its invocations used.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

// How long a host that delivers no events of a script, or reconciles no
// objects of a kind, waits to ask again.
const LEASE_INTERVAL: Duration = Duration::from_secs(5);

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

    // The kinds this host tries to reconcile, by script and kind.
    reconciling: Mutex<HashSet<(String, String)>>,

    // Wakes the refresh loop early, after this host reported a version.
    changed: Notify,

    pub(crate) sockets: Arc<Sockets>,

    // When the alarms of the objects of this host's shards run.
    alarms: Mutex<AlarmSchedule>,

    // Wakes the alarm loop after the schedule changed outside it.
    alarms_changed: Notify,

    // Where runs of alarms report what they came to.
    notes: mpsc::UnboundedSender<Note>,

    // The generation at which this host read each owned shard's alarms from
    // the worker, and the shards it is reading.
    listed: Mutex<HashMap<Shard, u64>>,

    listing: Mutex<HashSet<Shard>>,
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
            reconciling: Mutex::new(HashSet::new()),
            changed: Notify::new(),
            sockets,
            alarms: Mutex::new(AlarmSchedule::default()),
            alarms_changed: Notify::new(),
            notes,
            listed: Mutex::new(HashMap::new()),
            listing: Mutex::new(HashSet::new()),
        }
    }

    fn scripts(&self) -> Arc<Vec<HostScript>> {
        Arc::clone(&lock(&self.scripts))
    }

    fn refused(&self) -> Option<String> {
        lock(&self.refused).clone()
    }

    pub(crate) fn has_script(&self, name: &str) -> bool {
        self.scripts()
            .iter()
            .any(|script| script.name.as_str() == name)
    }

    // The active version of the script `name`, among the scripts that `pick`
    // chooses.
    fn active(&self, name: &str, pick: impl Fn(&HostScript) -> bool) -> Option<ContentDigest> {
        self.scripts()
            .iter()
            .find(|script| script.name.as_str() == name && pick(script))
            .and_then(|script| script.active.clone())
    }

    // The active version of `script`, to run an event of kind `event` with,
    // unless a used-up budget refuses it; `durable` names the object of an
    // event that goes to one.
    pub(crate) async fn admit(
        &self,
        script: &str,
        event: &str,
        durable: Option<String>,
    ) -> Result<Arc<LoadedVersion>, Failure> {
        let active = self.active(script, |_| true).ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("script {script} has no version loaded yet"),
            )
        })?;
        let refused = match durable {
            Some(_) => lock(&self.refused_durables).clone(),
            None => self.refused(),
        };
        if let Some(reason) = refused {
            Record::refused(script, &active, event, &reason, durable).print();
            return Err(failure(StatusCode::TOO_MANY_REQUESTS, reason));
        }

        self.version(active).await.map_err(|error| {
            failure(
                StatusCode::BAD_GATEWAY,
                format!("script {script} could not be loaded: {}", error.report()),
            )
        })
    }

    // A version's modules and env, read through the guest API on first use.
    async fn version(&self, id: ContentDigest) -> Result<Arc<LoadedVersion>> {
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
                    self.run_crons();
                    self.deliver();
                    self.reconcile();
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
        match time::timeout(wall, self.pool.ask(job)).await {
            Ok(answer) => answer.map_err(|error| {
                failure(StatusCode::SERVICE_UNAVAILABLE, error.report().to_string())
            }),
            Err(_) => Ok(Answer::TimedOut),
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

    // Forgets the versions and cron claims that no script uses any more, and
    // versions with secrets that changed, whose next invocation reads them
    // again.
    fn retain(&self, scripts: &[HostScript]) {
        let used: HashSet<ContentDigest> = scripts
            .iter()
            .flat_map(|script| script.active.iter().chain(&script.validating))
            .cloned()
            .collect();
        let builds: HashMap<&ContentDigest, &ContentDigest> = scripts
            .iter()
            .filter_map(|script| script.active.as_ref().zip(script.build.as_ref()))
            .collect();
        lock(&self.versions).retain(|id, version| {
            used.contains(id) && builds.get(id).is_none_or(|build| **build == version.build)
        });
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
        let validated = self
            .pool
            .ask(|reply| Job::Validate { version, reply })
            .await?;
        let error = validated.err().map(|error| error.report().to_string());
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
}
