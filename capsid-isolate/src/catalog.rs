use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{Category, ErrorReport, diagnostic, sync::lock};
use capsid_model::{
    job::schedule::Schedule,
    script::{Claimed, CronClaim, HostScript, HostView, LoadedVersion, Validation},
    time::UnixMillis,
};
use capsid_protocol::{
    ContentDigest,
    guest::{LOOPBACK, PATH_PREFIX},
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    sync::{Notify, oneshot},
    time,
};

use crate::{
    error::{Error, Result},
    executor::{Job, Pool, stopped},
    invocation::Event,
};

// How often the host reads the project's scripts.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

// How often the host reports what its invocations used.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

const GUEST_TIMEOUT: Duration = Duration::from_secs(30);

// The guest API on the agent's loopback listener.
struct Guest {
    client: reqwest::Client,

    base: String,
}

impl Guest {
    fn create() -> Result<Self> {
        Ok(Self {
            // Plain HTTP on loopback; no roots, so a bare image without a CA
            // bundle still builds the client.
            client: reqwest::Client::builder()
                .no_proxy()
                .tls_certs_only([])
                .timeout(GUEST_TIMEOUT)
                .build()?,
            base: format!("http://{LOOPBACK}{PATH_PREFIX}"),
        })
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self
            .client
            .get(format!("{}{path}", self.base))
            .send()
            .await?;
        Self::decode(response).await
    }

    async fn post<B: Serialize, T: DeserializeOwned>(&self, path: &str, body: &B) -> Result<T> {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .json(body)
            .send()
            .await?;
        Self::decode(response).await
    }

    async fn send<B: Serialize>(&self, path: &str, body: &B) -> Result<()> {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .json(body)
            .send()
            .await?;
        Self::accepted(response).await?;
        Ok(())
    }

    async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T> {
        Ok(Self::accepted(response).await?.json().await?)
    }

    async fn accepted(response: reqwest::Response) -> Result<reqwest::Response> {
        let status = response.status();
        if !status.is_success() {
            let message = response.text().await.unwrap_or_default();
            return Err(Error::failure(
                Category::from_status(status.as_u16()),
                format!("guest API answered {status}: {message}"),
            ));
        }
        Ok(response)
    }
}

// The project's scripts as this host last read them, and the versions it
// loaded.
pub(crate) struct Catalog {
    guest: Guest,

    pub(crate) pool: Pool,

    scripts: Mutex<Arc<Vec<HostScript>>>,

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
    pub(crate) fn create(pool: Pool) -> Result<Self> {
        Ok(Self {
            guest: Guest::create()?,
            pool,
            scripts: Mutex::new(Arc::new(Vec::new())),
            refused: Mutex::new(None),
            versions: Mutex::new(HashMap::new()),
            validating: Mutex::new(HashSet::new()),
            claims: Mutex::new(HashMap::new()),
            changed: Notify::new(),
        })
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
                Ok(HostView {
                    scripts, refused, ..
                }) => {
                    self.retain(&scripts);
                    self.limit(&scripts);
                    *lock(&self.scripts) = Arc::new(scripts);
                    *lock(&self.refused) = refused;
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
        self.pool.submit(
            &id,
            Job::Validate {
                version: Arc::clone(&version),
                reply,
            },
        )?;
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

        let version = self.version(active.clone()).await?;
        let (reply, answer) = oneshot::channel();
        self.pool.submit(
            &active,
            Job::Invoke {
                version,
                event: Event::Scheduled { cron, slot },
                reply,
            },
        )?;
        let _ = answer.await;
        Ok(())
    }
}
