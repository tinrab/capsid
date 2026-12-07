use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, PoisonError, RwLock},
    time::Duration,
};

use capsid_model::{
    job::schedule::Schedule,
    script::{Claimed, CronClaim, HostScript, LoadedVersion, Validation},
    time::UnixMillis,
};
use capsid_protocol::{
    ContentDigest,
    guest::{LOOPBACK, PATH_PREFIX},
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{Notify, oneshot};

use crate::{
    error::{Error, Result},
    executor::{Job, Pool},
    invocation::Event,
};

// How often the host reads the project's scripts.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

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

    async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T> {
        let status = response.status();
        if !status.is_success() {
            let message = response.text().await.unwrap_or_default();
            return Err(Error::Refused {
                status: status.as_u16(),
                message,
            });
        }
        Ok(response.json().await?)
    }
}

// The project's scripts as this host last read them, and the versions it
// loaded.
pub(crate) struct Catalog {
    guest: Guest,

    pub(crate) pool: Pool,

    scripts: RwLock<Arc<Vec<HostScript>>>,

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

impl Catalog {
    pub(crate) fn create(pool: Pool) -> Result<Self> {
        Ok(Self {
            guest: Guest::create()?,
            pool,
            scripts: RwLock::new(Arc::new(Vec::new())),
            versions: Mutex::new(HashMap::new()),
            validating: Mutex::new(HashSet::new()),
            claims: Mutex::new(HashMap::new()),
            changed: Notify::new(),
        })
    }

    fn scripts(&self) -> Arc<Vec<HostScript>> {
        Arc::clone(&self.scripts.read().unwrap_or_else(PoisonError::into_inner))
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
            .map(|(_, script)| Target {
                name: script.name.to_string(),
                active: script.active.clone(),
            })
    }

    pub(crate) fn named(&self, name: &str) -> Option<Target> {
        self.scripts()
            .iter()
            .find(|script| script.name.as_str() == name)
            .map(|script| Target {
                name: script.name.to_string(),
                active: script.active.clone(),
            })
    }

    // A version's modules and env, read through the guest API on first use.
    pub(crate) async fn version(&self, id: ContentDigest) -> Result<Arc<LoadedVersion>> {
        if let Some(version) = self
            .versions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
        {
            return Ok(Arc::clone(version));
        }

        let loaded: LoadedVersion = self.guest.get(&format!("/scripts/versions/{id}")).await?;
        if loaded.id != id {
            return Err(Error::Invalid(
                "the guest API returned another version".into(),
            ));
        }

        let loaded = Arc::new(loaded);
        self.versions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, Arc::clone(&loaded));
        Ok(loaded)
    }

    // Reads the project's scripts every second, loads new versions to
    // validate them, and runs the crons whose slot came.
    pub(crate) async fn refresh(self: Arc<Self>) {
        let mut interval = tokio::time::interval(REFRESH_INTERVAL);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = self.changed.notified() => {}
            }
            match self.guest.get::<Vec<HostScript>>("/scripts").await {
                Ok(scripts) => {
                    self.retain(&scripts);
                    *self.scripts.write().unwrap_or_else(PoisonError::into_inner) =
                        Arc::new(scripts);
                    self.validate();
                    self.schedule();
                }
                Err(error) => eprintln!("capsid-isolate: reading the scripts failed: {error}"),
            }
        }
    }

    // Forgets versions no script uses.
    fn retain(&self, scripts: &[HostScript]) {
        let used: HashSet<ContentDigest> = scripts
            .iter()
            .flat_map(|script| script.active.iter().chain(&script.validating))
            .cloned()
            .collect();
        self.versions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|id, _| used.contains(id));
    }

    fn validate(self: &Arc<Self>) {
        let scripts = self.scripts();
        for id in scripts.iter().flat_map(|script| &script.validating) {
            if !self
                .validating
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id.clone())
            {
                continue;
            }

            let catalog = Arc::clone(self);
            let id = id.clone();
            tokio::spawn(async move {
                if let Err(error) = catalog.load(id.clone()).await {
                    eprintln!("capsid-isolate: validating version {id} failed: {error}");
                    catalog
                        .validating
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&id);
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
            Ok(Err(error)) => Some(error.to_string()),
            Err(_) => return Err(Error::Invalid("the script executor stopped".into())),
        };
        let _: Claimed = self
            .guest
            .post(
                &format!("/scripts/versions/{id}/validated"),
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
                    let mut claims = self.claims.lock().unwrap_or_else(PoisonError::into_inner);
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
                        eprintln!("capsid-isolate: cron of script {name} failed: {error}");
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
