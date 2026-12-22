use std::{
    collections::HashMap,
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_core::{Category, ErrorReport, diagnostic, millis, retry::Backoff, sync::lock};
use capsid_model::{
    CustomObjectId, Name,
    kind::{
        CustomObject, MAX_WORK_WAIT_MS, PutFinalizerRequest, PutStatusRequest, Work, WorkClaim,
    },
};
use capsid_protocol::ContentDigest;
use serde::Deserialize;
use serde_json::Value;
use tokio::{
    task::{self, JoinSet},
    time,
};

use crate::{
    catalog::{Catalog, LEASE_INTERVAL},
    error::{Error, Result},
    invocation::Event,
};

// The wait before `reconcile` runs again for an object whose handler threw,
// which doubles with each failure up to the longest.
const RECONCILE_RETRY_DELAY: Duration = Duration::from_secs(1);

const MAX_RECONCILE_RETRY_DELAY: Duration = Duration::from_mins(5);

impl Catalog {
    // Starts reconciling each kind that a script's active version reconciles;
    // only the host that holds a kind's lease reconciles it.
    pub(crate) fn reconcile(self: &Arc<Self>) {
        for script in self.scripts().iter() {
            if script.active.is_none() {
                continue;
            }

            for kind in &script.kinds {
                let key = (script.name.to_string(), kind.clone());
                if !lock(&self.reconciling).insert(key.clone()) {
                    continue;
                }

                let catalog = Arc::clone(self);
                tokio::spawn(async move {
                    Arc::clone(&catalog).reconcile_kind(&key.0, &key.1).await;
                    lock(&catalog.reconciling).remove(&key);
                });
            }
        }
    }

    // Brings about a kind's objects while the script reconciles it: asks for
    // the objects that changed, waiting while none did, starts `reconcile` for
    // each of them and for each one due again, and acknowledges the answer
    // with the next ask. Every object comes again when the host takes the
    // lease and each `resync_every_ms`. Each object runs on its own, so a slow
    // handler holds up only its object, which runs once at a time.
    async fn reconcile_kind(self: Arc<Self>, name: &str, kind: &str) {
        let path = format!("/kinds/{kind}/work");
        let mut after = None;
        let mut more = false;
        let mut resync_at: Option<Instant> = None;
        let mut runs = Runs::default();
        loop {
            runs.collect(kind);
            let Some(active) = self.active(name, |script| script.kinds.contains(kind)) else {
                return;
            };
            if self.refused().is_some() {
                time::sleep(LEASE_INTERVAL).await;
                continue;
            }

            let now = Instant::now();
            let all = resync_at.is_none_or(|at| at <= now);
            let wait = if more { Duration::ZERO } else { runs.wait(now) };
            let claim = WorkClaim {
                after,
                all,
                wait_ms: millis(wait),
            };
            let work: Work = match self.guest.post_as(&path, name, &claim).await {
                Ok(work) => work,
                Err(error) => {
                    diagnostic::warning!(
                        "capsid-isolate: asking for the objects of kind {kind} failed: {}",
                        error.report()
                    );
                    time::sleep(LEASE_INTERVAL).await;
                    continue;
                }
            };
            if !work.held {
                after = None;
                resync_at = None;
                // This stops the handlers that still run, and forgets what
                // the others came to.
                runs = Runs::default();
                time::sleep(LEASE_INTERVAL).await;
                continue;
            }

            if all {
                resync_at = Some(Instant::now() + Duration::from_millis(work.resync_every_ms));
            }

            after = Some(work.next);
            more = work.more;
            let now = Instant::now();
            for object in work.objects {
                runs.due.insert(object.id, Retry::new(object, now));
            }

            for retry in runs.ready(now) {
                let catalog = Arc::clone(&self);
                let (name, kind, active) = (name.to_owned(), kind.to_owned(), active.clone());
                let object = retry.object.clone();
                runs.start(retry, async move {
                    catalog.run_reconcile(&name, &kind, &active, &object).await
                });
            }
        }
    }

    // Runs `reconcile` for one object and writes back the status and
    // finalizers it asked for; when to run it again, if it asked.
    async fn run_reconcile(
        &self,
        name: &str,
        kind: &str,
        active: &ContentDigest,
        object: &CustomObject,
    ) -> Result<Option<Duration>> {
        let version = self.version(active.clone()).await?;
        let event = Event::Reconcile(Box::new(object.clone()));
        let answer = self.pool.invoke(version, event).await?;
        let response = answer.into_reply(name).map_err(|(status, message)| {
            Error::failure(Category::from_status(status.as_u16()), message)
        })?;
        let body = response.body.collect().await.map_err(|error| {
            Error::internal("reading what reconcile returned failed").with_source(error)
        })?;
        let reconciled: Reconciled = serde_json::from_slice(&body).map_err(|error| {
            Error::internal("reconcile returned an invalid outcome").with_source(error)
        })?;

        let objects = format!("/kinds/{kind}/objects/{}", object.id);
        if let Some(status) = reconciled.status
            && status != object.status
        {
            let request = PutStatusRequest {
                status,
                if_revision: Some(object.revision),
            };
            let _: CustomObject = self
                .guest
                .post_as(&format!("{objects}/status"), name, &request)
                .await?;
        }

        let holds = reconciled
            .finalize
            .into_iter()
            .filter(|name| !object.finalizers.contains(name))
            .map(|name| (name, true));
        let lets_go = reconciled
            .release
            .into_iter()
            .filter(|name| object.finalizers.contains(name))
            .map(|name| (name, false));
        for (finalizer, held) in holds.chain(lets_go) {
            let request = PutFinalizerRequest {
                name: finalizer,
                held,
            };
            let _: CustomObject = self
                .guest
                .post_as(&format!("{objects}/finalizer"), name, &request)
                .await?;
        }
        Ok(reconciled.after_ms.map(Duration::from_millis))
    }
}

// What a `reconcile` handler asked for.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reconciled {
    #[serde(default)]
    status: Option<Value>,

    #[serde(default)]
    finalize: Vec<Name>,

    #[serde(default)]
    release: Vec<Name>,

    #[serde(default)]
    after_ms: Option<u64>,
}

// An object of a kind that `reconcile` runs for at `at`, with the waits after
// its handler threw.
struct Retry {
    object: CustomObject,

    at: Instant,

    backoff: Backoff,
}

impl Retry {
    fn new(object: CustomObject, at: Instant) -> Self {
        Self {
            object,
            at,
            backoff: Backoff::new(RECONCILE_RETRY_DELAY, MAX_RECONCILE_RETRY_DELAY),
        }
    }

    fn failed(mut self, now: Instant) -> Self {
        self.at = now + self.backoff.next();
        self
    }
}

// The objects of one kind that wait for `reconcile`, and those whose handler
// runs, with the task it runs in.
#[derive(Default)]
struct Runs {
    due: HashMap<CustomObjectId, Retry>,

    busy: HashMap<CustomObjectId, task::Id>,

    running: JoinSet<(Retry, Result<Option<Duration>>)>,
}

impl Runs {
    fn start(
        &mut self,
        retry: Retry,
        run: impl Future<Output = Result<Option<Duration>>> + Send + 'static,
    ) {
        let id = retry.object.id;
        let task = self.running.spawn(async move { (retry, run.await) });
        self.busy.insert(id, task.id());
    }

    // Takes what the handlers that ended came to.
    fn collect(&mut self, kind: &str) {
        while let Some(finished) = self.running.try_join_next() {
            let (retry, ran) = match finished {
                Ok(finished) => finished,
                Err(error) => {
                    // The object comes again with the next resync.
                    self.busy.retain(|_, task| *task != error.id());
                    diagnostic::warning!(
                        "capsid-isolate: reconciling an object of kind {kind} failed: {}",
                        error.report()
                    );
                    continue;
                }
            };
            let id = retry.object.id;
            self.busy.remove(&id);
            let now = Instant::now();
            match ran {
                Ok(None) => {}
                // A newer copy of the object that came meanwhile runs instead
                // of a wait the old one asked for.
                Ok(Some(again)) => {
                    self.due
                        .entry(id)
                        .or_insert_with(|| Retry::new(retry.object, now + again));
                }
                // The object went while its handler ran.
                Err(error) if error.category() == Category::NotFound => {}
                Err(error) => {
                    diagnostic::warning!(
                        "capsid-isolate: reconciling {kind}/{} failed: {}",
                        retry.object.name,
                        error.report()
                    );
                    self.due.entry(id).or_insert_with(|| retry.failed(now));
                }
            }
        }
    }

    // How long to wait for work before an object is due again. A handler that
    // ends may have changed an object or asked to run again soon, so the ask
    // waits no more than a retry while one runs.
    fn wait(&self, now: Instant) -> Duration {
        let longest = if self.busy.is_empty() {
            Duration::from_millis(MAX_WORK_WAIT_MS)
        } else {
            RECONCILE_RETRY_DELAY
        };
        self.due
            .iter()
            .filter(|(id, _)| !self.busy.contains_key(id))
            .map(|(_, retry)| retry.at.saturating_duration_since(now))
            .fold(longest, Duration::min)
    }

    // Takes the objects that are due and whose handler doesn't run.
    fn ready(&mut self, now: Instant) -> Vec<Retry> {
        self.due
            .extract_if(|id, retry| retry.at <= now && !self.busy.contains_key(id))
            .map(|(_, retry)| retry)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{KindId, ProjectId};

    use super::*;

    fn object() -> Result<CustomObject> {
        Ok(serde_json::from_value(serde_json::json!({
            "id": CustomObjectId::new(),
            "kind": KindId::new(),
            "kind_name": "counter",
            "project": ProjectId::DEFAULT,
            "name": "one",
            "spec": {},
            "generation": 1,
            "revision": 1,
            "created_at": 1,
            "updated_at": 1,
        }))?)
    }

    fn broken() -> Result<Option<Duration>, Error> {
        panic!("a handler's task broke")
    }

    #[tokio::test]
    async fn test_an_object_whose_run_panicked_can_run_again() -> Result {
        let mut runs = Runs::default();
        let now = Instant::now();
        let object = object()?;
        runs.start(Retry::new(object.clone(), now), async { broken() });
        runs.due.insert(object.id, Retry::new(object, now));
        assert!(runs.ready(now).is_empty());

        while !runs.busy.is_empty() {
            task::yield_now().await;
            runs.collect("counter");
        }
        assert_eq!(runs.ready(now).len(), 1);
        Ok(())
    }
}
