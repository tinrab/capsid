use std::{
    collections::VecDeque,
    fs, mem,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport as _, IgnoreNotFound as _, diagnostic, sync::lock};
use capsid_protocol::{
    ContentDigest,
    durable::{Commit, ObjectQuery},
};
use tokio::{task, time};

use crate::{
    executor::{
        Breach, Executor, Forgotten, Job,
        objects::{MAX_QUEUED, Object, Phase, Queued},
        state::Wake,
    },
    invocation::{Answer, ObjectName, Outcome, Record, durable_event, evict_event},
    storage::{CommitError, Database, Meta, StorageError, Stored, files},
};

// How long a commit or a read of an object's database may take before the
// object is reset.
const STORAGE_TIMEOUT: Duration = Duration::from_secs(30);

// Why an object is reset.
enum Cause {
    // Its storage or a gate failed; its local database is discarded, as it
    // may hold a commit the worker never acknowledged.
    Reset(String),

    // Its isolate broke a limit.
    Exceeded(Breach),
}

impl Cause {
    fn answer(&self) -> Answer {
        match self {
            Self::Reset(reason) => Answer::Reset(reason.clone()),
            Self::Exceeded(breach) => Answer::Exceeded(*breach),
        }
    }

    fn reason(&self) -> String {
        match self {
            Self::Reset(reason) => format!("the durable was reset: {reason}"),
            Self::Exceeded(breach) => breach.describe().to_owned(),
        }
    }
}

// The local copy of an object's database, when it can be trusted: closed
// cleanly, so no log is left that may hold an unacknowledged commit, and
// last written under the shard's current generation, so no other host wrote
// the object since.
fn local(path: &Path, storage_mib: u32, generation: u64) -> Option<(Database, Meta)> {
    if !path.exists() {
        return None;
    }

    let [_, wal, _] = files(path);
    if fs::metadata(&wal).is_ok_and(|metadata| metadata.len() > 0) {
        return None;
    }

    let (database, meta) = Database::open(path, storage_mib).ok()?;
    (meta.generation == generation).then_some((database, meta))
}

fn discard(path: &Path) -> Result<(), StorageError> {
    for file in files(path) {
        fs::remove_file(&file).ignore_not_found()?;
    }
    Ok(())
}

fn write(path: &Path, data: &[u8]) -> Result<(), StorageError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    fs::write(path, data)?;
    Ok(())
}

impl Executor {
    // Queues a request for its object, opening the object on its first one.
    pub(crate) fn enqueue(&mut self, queued: Queued) {
        if let Err(error) = self.prepare(&queued.version) {
            Record::failed(
                &queued.version,
                "durable-fetch",
                &error.report().to_string(),
            )
            .emit(&self.meters);
            let _ = queued.reply.send(Answer::Unloadable(error));
            return;
        }

        let name = queued.address.name.clone();
        let created = {
            let mut guard = lock(&self.objects);
            let objects = &mut *guard;
            let created = !objects.table.contains_key(&name);
            if created {
                let incarnation = objects.incarnation();
                objects.table.insert(
                    name.clone(),
                    Object::new(
                        queued.address.clone(),
                        queued.version.id.clone(),
                        incarnation,
                    ),
                );
            }

            let Some(object) = objects.table.get_mut(&name) else {
                return;
            };
            if object.queue.len() >= MAX_QUEUED {
                let _ = queued.reply.send(Answer::Unavailable(format!(
                    "{MAX_QUEUED} requests already wait for {}",
                    name.describe()
                )));
                return;
            }

            // A newer generation means the shard was another host's since
            // this object opened, so what it holds may be stale: it resets,
            // and the requests waiting for it open it again from the
            // worker's copy.
            let newer = queued.address.generation > object.address.generation;
            if newer && object.failure.is_none() {
                object.failure = Some(format!(
                    "its shard came back to this host at generation {}",
                    queued.address.generation
                ));
            }

            // One at the same generation may bring the class's new limits.
            if queued.address.generation == object.address.generation {
                object.address = queued.address.clone();
            }

            object.queue.push_back(queued);
            objects.attention.insert(name.clone());
            created
        };
        if created {
            self.open(&name);
        }

        self.attend();
    }

    // Opens an object from its local database, or asks the worker for its
    // copy.
    fn open(&self, name: &ObjectName) {
        let mut guard = lock(&self.objects);
        let objects = &mut *guard;
        let path = objects.path(name);
        let committer = Arc::clone(&objects.committer);
        let Some(object) = objects.table.get_mut(name) else {
            return;
        };
        let address = object.address.clone();
        if let Some((database, meta)) = local(&path, address.storage_mib, address.generation) {
            object.phase = Phase::Open(Box::new(database));
            object.committed = meta.sequence;
            object.acknowledged = meta.sequence;
            return;
        }

        if let Err(error) = discard(&path) {
            object.failure = Some(format!(
                "its local database could not be removed: {}",
                error.report()
            ));
            objects.attention.insert(name.clone());
            return;
        }

        let wakes = self.completions.clone();
        let name = name.clone();
        task::spawn_local(async move {
            let query = ObjectQuery {
                shard: address.shard,
                generation: address.generation,
            };
            let load = committer.load(address.class, &name.key, query);
            let result = time::timeout(STORAGE_TIMEOUT, load)
                .await
                .unwrap_or(Err(CommitError::TimedOut));
            let _ = wakes.send(Wake::Loaded { name, result });
        });
    }

    // Opens an object with the database the worker sent, or a new one.
    pub(crate) fn loaded(
        &mut self,
        name: &ObjectName,
        result: Result<Option<Stored>, CommitError>,
    ) {
        let created = {
            let mut guard = lock(&self.objects);
            let objects = &mut *guard;
            let path = objects.path(name);
            let Some(object) = objects.table.get_mut(name) else {
                return;
            };
            if !matches!(object.phase, Phase::Opening) {
                return;
            }

            let storage_mib = object.address.storage_mib;
            let opened = match result {
                Ok(Some(stored)) if !stored.data.is_empty() => write(&path, &stored.data)
                    .and_then(|()| Database::open(&path, storage_mib))
                    .map(|(database, _)| (database, stored.sequence, false))
                    .map_err(|error| {
                        format!("its storage could not be opened: {}", error.report())
                    }),
                Ok(_) => Database::create(&path, storage_mib)
                    .map(|database| (database, 0, true))
                    .map_err(|error| {
                        format!("its storage could not be created: {}", error.report())
                    }),
                Err(error) => Err(format!("its storage could not be read: {}", error.report())),
            };
            match opened {
                Ok((database, sequence, created)) => {
                    object.phase = Phase::Open(Box::new(database));
                    object.committed = sequence;
                    object.acknowledged = sequence;
                    if created {
                        objects.touched.push(name.clone());
                    }

                    objects.attention.insert(name.clone());
                    created
                }
                Err(reason) => {
                    object.failure = Some(reason);
                    objects.attention.insert(name.clone());
                    false
                }
            }
        };
        // A new database's schema is its first commit.
        if created {
            self.finish_turn(true);
        }

        self.attend();
    }

    // Commits or rolls back the transactions the last turn opened; a commit
    // becomes the object's next unsent one.
    pub(crate) fn finish_turn(&self, commit: bool) {
        let mut guard = lock(&self.objects);
        let objects = &mut *guard;
        for name in mem::take(&mut objects.touched) {
            let Some(object) = objects.table.get_mut(&name) else {
                continue;
            };
            let Phase::Open(database) = &mut object.phase else {
                continue;
            };
            let finished = if commit {
                let meta = Meta {
                    sequence: object.committed + 1,
                    generation: object.address.generation,
                };
                database.finish(meta).map(|frames| {
                    frames.map(|frames| Commit {
                        class: object.address.class,
                        shard: object.address.shard,
                        generation: meta.generation,
                        key: name.key.clone(),
                        sequence: meta.sequence,
                        page_size: database.page_size(),
                        size_pages: frames.size_pages,
                        pages: frames.pages,
                    })
                })
            } else {
                database.rollback().map(|()| None)
            };
            match finished {
                Ok(Some(commit)) => {
                    object.committed = commit.sequence;
                    object.unsent.push_back(commit);
                }
                Ok(None) => {}
                Err(error) => {
                    object.failure = Some(format!("its storage failed: {}", error.report()));
                }
            }

            objects.attention.insert(name);
        }
    }

    // Works through the objects whose state changed: resets those that
    // failed, opens their gates, sends their commits, and runs the requests
    // that wait for them.
    pub(crate) fn attend(&mut self) {
        if self.attending {
            return;
        }

        self.attending = true;
        loop {
            let names: Vec<ObjectName> = lock(&self.objects).attention.drain().collect();
            if names.is_empty() {
                break;
            }

            for name in names {
                self.attend_one(&name);
            }
        }

        self.attending = false;
    }

    fn attend_one(&mut self, name: &ObjectName) {
        let failure = {
            let mut objects = lock(&self.objects);
            let Some(object) = objects.table.get_mut(name) else {
                return;
            };
            let failure = object.failure.take();
            if failure.is_none() {
                object.settle_gates();
            }
            failure
        };
        if let Some(reason) = failure {
            self.break_object(name, &Cause::Reset(reason));
            return;
        }

        self.send(name);
        self.pump(name);
    }

    // Sends the object's next commit when none is on its way; with nothing
    // unacknowledged, a long log goes into the database file.
    fn send(&self, name: &ObjectName) {
        let mut guard = lock(&self.objects);
        let objects = &mut *guard;
        let committer = Arc::clone(&objects.committer);
        let Some(object) = objects.table.get_mut(name) else {
            return;
        };
        if object.sending.is_some() {
            return;
        }

        let acknowledged = !object.gate_closed();
        let Phase::Open(database) = &mut object.phase else {
            return;
        };
        let Some(commit) = object.unsent.pop_front() else {
            if acknowledged && let Err(error) = database.checkpoint() {
                object.failure = Some(format!("its checkpoint failed: {}", error.report()));
                objects.attention.insert(name.clone());
            }
            return;
        };
        let sequence = commit.sequence;
        object.sending = Some(sequence);
        let wakes = self.completions.clone();
        let name = name.clone();
        task::spawn_local(async move {
            let result = time::timeout(STORAGE_TIMEOUT, committer.commit(commit))
                .await
                .unwrap_or(Err(CommitError::TimedOut));
            let _ = wakes.send(Wake::Acknowledged {
                name,
                sequence,
                result,
            });
        });
    }

    pub(crate) fn acknowledged(
        &mut self,
        name: &ObjectName,
        sequence: u64,
        result: Result<u64, CommitError>,
    ) {
        let forgotten = {
            let mut guard = lock(&self.objects);
            let objects = &mut *guard;
            let Some(object) = objects.table.get_mut(name) else {
                return;
            };
            if matches!(object.phase, Phase::Broken) {
                objects.table.remove(name)
            } else {
                if object.sending != Some(sequence) {
                    return;
                }

                object.sending = None;
                match result {
                    Ok(acknowledged) if acknowledged == sequence => {
                        object.acknowledged = sequence;
                    }
                    Ok(acknowledged) => {
                        let error = CommitError::Mismatch {
                            sent: sequence,
                            acknowledged,
                        };
                        object.failure = Some(error.to_string());
                    }
                    Err(error) => {
                        object.failure = Some(format!("its commit failed: {}", error.report()));
                    }
                }

                objects.attention.insert(name.clone());
                None
            }
        };
        if let Some(object) = forgotten {
            self.requeue(object.queue);
        }

        self.attend();
    }

    // Runs the object's waiting requests, unless its input gate is closed.
    // A request for a newer version waits until the object is quiet, then
    // the object moves to that version with a new instance.
    fn pump(&mut self, name: &ObjectName) {
        loop {
            let (version, busy) = {
                let objects = lock(&self.objects);
                let Some(object) = objects.table.get(name) else {
                    return;
                };
                if !object.is_open() || object.exclusive.is_some() || object.failure.is_some() {
                    return;
                }

                let Some(front) = object.queue.front() else {
                    return;
                };
                let moving = front.version.id != object.version;
                (object.version.clone(), moving.then(|| !object.quiet()))
            };
            if busy == Some(true) || (busy == Some(false) && self.running_on(&version, name)) {
                return;
            }

            let queued = {
                let mut guard = lock(&self.objects);
                let objects = &mut *guard;
                let incarnation = if busy.is_some() {
                    Some(objects.incarnation())
                } else {
                    None
                };
                let Some(object) = objects.table.get_mut(name) else {
                    return;
                };
                if let Some(incarnation) = incarnation
                    && let Some(front) = object.queue.front()
                {
                    let version = mem::replace(&mut object.version, front.version.id.clone());
                    let old = mem::replace(&mut object.incarnation, incarnation);
                    self.forgotten.push(Forgotten {
                        version,
                        name: name.clone(),
                        incarnation: old,
                    });
                }

                object.used = Instant::now();
                let incarnation = object.incarnation;
                object.queue.pop_front().map(|queued| (queued, incarnation))
            };
            let Some((queued, incarnation)) = queued else {
                return;
            };
            let Queued {
                version,
                address,
                request,
                reply,
            } = queued;
            // Its client stopped waiting; it must not run unseen.
            if reply.is_closed() {
                continue;
            }

            let (kind, meta, body) = durable_event(&address, request, incarnation);
            self.run(&version, kind, &meta, body, reply, Some(address.name));
        }
    }

    // Whether an invocation of `version` still runs on the object.
    fn running_on(&self, version: &ContentDigest, name: &ObjectName) -> bool {
        self.isolates
            .get(version)
            .and_then(|isolate| {
                isolate.with_state(|state| {
                    state
                        .invocations
                        .values()
                        .any(|invocation| invocation.object.as_ref() == Some(name))
                })
            })
            .unwrap_or_default()
    }

    // Resets an object: fails what its gates hold and what runs on it, closes
    // its database, and runs its waiting requests again on a new instance.
    fn break_object(&mut self, name: &ObjectName, cause: &Cause) {
        let reason = cause.reason();
        let (version, incarnation, queue, discarded, opened) = {
            let mut guard = lock(&self.objects);
            let objects = &mut *guard;
            let path = objects.path(name);
            let Some(object) = objects.table.get_mut(name) else {
                return;
            };
            object.fail_gates(&reason, || cause.answer());
            let opened = !matches!(object.phase, Phase::Opening);
            let discarded = matches!(cause, Cause::Reset(_)) || object.gate_closed();
            // Dropping the database closes it, which rolls back an open
            // transaction, before its files go.
            object.phase = Phase::Broken;
            object.unsent.clear();
            object.exclusive = None;
            let version = object.version.clone();
            let incarnation = object.incarnation;
            let queue = if object.sending.is_some() {
                VecDeque::new()
            } else {
                objects
                    .table
                    .remove(name)
                    .map_or_else(VecDeque::new, |object| object.queue)
            };
            (
                version,
                incarnation,
                queue,
                discarded.then_some(path),
                opened,
            )
        };
        diagnostic::warning!("capsid-isolate: {} was reset: {reason}", name.describe());
        if let Some(path) = discarded
            && let Err(error) = discard(&path)
        {
            diagnostic::warning!(
                "capsid-isolate: removing the database of {} failed: {}",
                name.describe(),
                error.report()
            );
        }

        if let Some(isolate) = self.isolates.get(&version) {
            isolate.with_state(|state| {
                let running: Vec<u32> = state
                    .invocations
                    .iter()
                    .filter(|(_, invocation)| invocation.object.as_ref() == Some(name))
                    .map(|(id, _)| *id)
                    .collect();
                for id in running {
                    if let Some(mut current) = state.invocations.remove(&id) {
                        current.answer(cause.answer());
                        current.error = Some(reason.clone());
                        Record::finished(&state.script, &state.version, &current, Outcome::Reset)
                            .emit(&state.meters);
                    }
                }
            });
            self.forgotten.push(Forgotten {
                version,
                name: name.clone(),
                incarnation,
            });
        }

        // Requests that waited for an object that never opened would only
        // wait for the same failure again.
        if opened {
            self.requeue(queue);
        } else {
            for queued in queue {
                let _ = queued.reply.send(Answer::Unavailable(format!(
                    "{} could not open: {reason}",
                    name.describe()
                )));
            }
        }
    }

    // Resets every object whose instance lived in `version`'s isolate, which
    // broke a limit; its invocations were answered already.
    pub(crate) fn break_version(&mut self, version: &ContentDigest, breach: Breach) {
        let names: Vec<ObjectName> = lock(&self.objects)
            .table
            .iter()
            .filter(|(_, object)| object.version == *version)
            .map(|(name, _)| name.clone())
            .collect();
        for name in names {
            self.break_object(&name, &Cause::Exceeded(breach));
        }

        self.forgotten
            .retain(|forgotten| forgotten.version != *version);
    }

    fn requeue(&mut self, queue: VecDeque<Queued>) {
        for queued in queue {
            self.retry.push_back(Job::Durable {
                version: queued.version,
                address: queued.address,
                request: queued.request,
                reply: queued.reply,
            });
        }
    }

    // Drops an object's instance from its version's runtime layer.
    pub(crate) fn forget(&mut self, forgotten: &Forgotten) {
        let Forgotten {
            version,
            name,
            incarnation,
        } = forgotten;
        let Some(isolate) = self.isolates.get(version) else {
            return;
        };
        let Some(budget) = isolate.with_state(|state| Duration::from_millis(state.limits.cpu_ms))
        else {
            return;
        };
        let (kind, meta) = evict_event(name, *incarnation);
        let turn = self.watchdog.enter(self.slot, isolate.handle(), budget);
        isolate.dispatch(None, kind, &meta, None);
        let (used, breach) = turn.finish();
        self.settle(version, None, used, breach);
    }

    // Resets objects whose exclusive section ran too long, and evicts those
    // with nothing to do for their class's idle time.
    pub(crate) fn sweep_objects(&mut self, now: Instant) {
        let (overdue, idle) = {
            let objects = lock(&self.objects);
            let mut overdue = Vec::new();
            let mut idle = Vec::new();
            for (name, object) in &objects.table {
                if object
                    .exclusive
                    .as_ref()
                    .is_some_and(|exclusive| exclusive.deadline <= now)
                {
                    overdue.push(name.clone());
                } else if object.is_open()
                    && object.queue.is_empty()
                    && object.exclusive.is_none()
                    && object.failure.is_none()
                    && object.quiet()
                    && now.duration_since(object.used) >= object.address.idle
                {
                    idle.push((name.clone(), object.version.clone()));
                }
            }
            (overdue, idle)
        };
        for name in overdue {
            self.break_object(
                &name,
                &Cause::Reset("its exclusive section ran longer than 30 seconds".to_owned()),
            );
        }

        for (name, version) in idle {
            if self.running_on(&version, &name) {
                continue;
            }

            // Closing the database moves its log into the file, which the
            // worker's copy matches.
            let removed = lock(&self.objects).table.remove(&name);
            if let Some(object) = removed {
                self.forgotten.push(Forgotten {
                    version,
                    name,
                    incarnation: object.incarnation,
                });
            }
        }

        self.attend();
    }
}
