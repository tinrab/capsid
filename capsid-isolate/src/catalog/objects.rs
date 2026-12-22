use std::{
    collections::{BTreeMap, HashSet},
    future,
    sync::Arc,
    time::Duration,
};

use capsid_core::{ErrorReport, diagnostic, len_u64, sync::lock};
use capsid_model::{
    DURABLE_KEY, DurableClassId,
    durable::{ObjectState, StoredState, shard_of},
    script::{HostClass, OwnedShard},
    time::UnixMillis,
};
use capsid_protocol::durable::{
    AlarmQuery, ObjectQuery, StoredAlarm, alarms_path, object_state_path,
};
use hyper::StatusCode;
use tokio::{sync::mpsc, time};

use crate::{
    alarms::{Due, Note, Ran},
    catalog::Catalog,
    executor::{Job, Shard},
    invocation::{
        Address, AlarmRun, Answer, Call, Failure, HttpRequest, HttpResponse, ObjectEvent,
        ObjectName, SocketEvent, failure,
    },
    sockets::{CLOSE_RESTART, Described},
};

impl Catalog {
    // Lets go of what belongs to shards this host no longer owns: their
    // sockets close, telling clients to connect again, their open answers end
    // a little later, and their alarms become the new owner's.
    pub(crate) fn release(&self, classes: &[HostClass]) {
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
        lock(&self.alarms).retain(|(class, key)| {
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
        self.alarms_changed.notify_one();
    }

    // Reads, from the worker's index, the alarms of each shard this host
    // owns at a generation it hasn't read yet. A read that fails is tried
    // again at the next refresh.
    pub(crate) fn list_alarms(self: &Arc<Self>) {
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
            let mut schedule = lock(&self.alarms);
            for alarm in alarms {
                let at = UnixMillis::from_ms(alarm.due_at_ms);
                schedule.listed((query.class, alarm.key), at);
            }
        }

        lock(&self.listed).insert((query.class, query.shard), query.generation);
        self.alarms_changed.notify_one();
    }

    // Runs the alarms of this host's objects when they are due, and takes
    // what storage and the runs report.
    pub(crate) async fn run_alarms(self: Arc<Self>, mut notes: mpsc::UnboundedReceiver<Note>) {
        loop {
            let next = lock(&self.alarms).next();
            let wait = next.map(|at| at.duration_since(UnixMillis::now()));
            tokio::select! {
                note = notes.recv() => match note {
                    Some(Note::Set { target, at, changed }) => {
                        lock(&self.alarms).set(target, at, changed);
                    }
                    Some(Note::Ran { target, ran }) => {
                        lock(&self.alarms).ran(&target, ran, UnixMillis::now());
                    }
                    None => return,
                },
                () = self.alarms_changed.notified() => {}
                () = sleep_for(wait) => {}
            }
            let due = lock(&self.alarms).due(UnixMillis::now());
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
        let awake = match self.active(served.script.as_str(), |_| true) {
            Some(active) => {
                let version = self.version(active).await.map_err(|error| {
                    failure(StatusCode::BAD_GATEWAY, error.report().to_string())
                })?;
                let name = name.clone();
                self.pool
                    .ask(|reply| Job::Inspect {
                        version,
                        name,
                        reply,
                    })
                    .await
                    .map_err(|error| {
                        failure(StatusCode::SERVICE_UNAVAILABLE, error.report().to_string())
                    })?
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
        let version = self
            .admit(
                served.script.as_str(),
                event.kind(),
                Some(format!("{class}/{key}")),
            )
            .await?;
        if !matches!(event, ObjectEvent::Delete) {
            self.pool.meters.request(served.id, owned.index);
        }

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
