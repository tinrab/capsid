use std::{
    collections::VecDeque,
    fs, mem,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport as _, IgnoreNotFound as _, diagnostic, len_u64, sync::lock};
use capsid_model::time::UnixMillis;
use capsid_protocol::{
    ContentDigest,
    durable::{Commit, ObjectQuery},
};
use tokio::{
    sync::{mpsc, oneshot},
    task, time,
};

use crate::{
    alarms::Note,
    executor::{
        Breach, Executor, Forgotten, Job, Shard, kept,
        objects::{EXCLUSIVE_TIMEOUT, MOVE_GRACE, Object, Phase, Queued, Reset, RunningAlarm},
        state::{AlarmMark, EndedAlarm, Wake},
        unencoded,
    },
    invocation::{
        Answer, Dispatch, HttpResponse, Leaving, ObjectEvent, ObjectName, Outcome, Record,
        durable_event, evict_event,
    },
    sockets::{CLOSE_ERROR, CLOSE_NORMAL},
    storage::{CommitError, Database, Meta, StorageError, Stored, discard, files},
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

    // Its commit would have grown it past its project's quota; its local
    // database is discarded too.
    Full(String),
}

impl Cause {
    fn answer(&self) -> Answer {
        match self {
            Self::Reset(reason) => Answer::Reset(reason.clone()),
            Self::Full(reason) => Answer::Full(reason.clone()),
            Self::Exceeded(breach) => Answer::Exceeded(*breach),
        }
    }

    fn reason(&self) -> String {
        match self {
            Self::Reset(reason) | Self::Full(reason) => format!("the durable was reset: {reason}"),
            Self::Exceeded(breach) => breach.describe().to_owned(),
        }
    }
}

// What a reset leaves of an object.
struct Broken {
    version: ContentDigest,

    incarnation: u64,

    shard: Shard,

    // The events that waited for it.
    queue: VecDeque<Queued>,

    // Whether its storage had opened.
    opened: bool,
}

// What the next event of an object asks of the instance it has.
enum Next {
    // To run it.
    Run,

    // To make way for a new instance, as nothing holds it any more, or once
    // it is quiet.
    Replace,

    Wait,
}

// The local copy of an object's database, when it can be trusted: closed
// cleanly, so no log is left that may hold an unacknowledged commit, and
// last written under the shard's current generation, so no other host wrote
// the object since.
fn local(path: &Path, storage_mib: u32, generation: u64) -> Option<(Database, Meta)> {
    let [_, wal, _] = files(path);
    let log = fs::metadata(&wal).ignore_not_found().ok()?;
    if log.is_some_and(|log| log.len() > 0) {
        return None;
    }

    let (database, meta) = Database::open(path, storage_mib).ok()?;
    (meta.generation == generation).then_some((database, meta))
}

// Tells the host's schedule the alarm an object's storage holds.
fn note(alarms: &mpsc::UnboundedSender<Note>, object: &Object, at: Option<u64>, changed: bool) {
    let _ = alarms.send(Note::Set {
        target: (object.address.class, object.address.name.key.clone()),
        at: at.map(UnixMillis::from_ms),
        changed,
    });
}

fn unread_alarm(error: &StorageError) -> String {
    format!("its alarm could not be read: {}", error.report())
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
                queued.event.kind(),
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
            // Each socket and alarm has at most one event waiting, so only
            // requests count against the limit; the request that creates the
            // object always enters, since an object refused its first event
            // would never open.
            let requests = object
                .queue
                .iter()
                .filter(|queued| matches!(queued.event, ObjectEvent::Fetch(_)))
                .count();
            let waiting = queued.address.limits.waiting;
            if !created
                && matches!(queued.event, ObjectEvent::Fetch(_))
                && len_u64(requests) >= waiting
            {
                let _ = queued.reply.send(Answer::Unavailable(format!(
                    "{waiting} requests already wait for {}",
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
        let committer = Arc::clone(&objects.committer);
        let alarms = objects.alarms.clone();
        let Some(address) = objects.address(name) else {
            return;
        };
        let path = objects.path(&address);
        objects.kept.take(&path);
        let Some(object) = objects.table.get_mut(name) else {
            return;
        };
        if let Some((database, meta)) = local(&path, address.storage_mib, address.generation)
            && let Ok(alarm) = database.alarm()
        {
            object.phase = Phase::Open(Box::new(database));
            object.committed = meta.sequence;
            object.acknowledged = meta.sequence;
            object.alarm = alarm;
            note(&alarms, object, alarm, false);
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

        let wakes = self.wakes.clone();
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
            let alarms = objects.alarms.clone();
            let Some(address) = objects.address(name) else {
                return;
            };
            let path = objects.path(&address);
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
            let opened = opened.and_then(|(database, sequence, created)| {
                let alarm = database.alarm().map_err(|error| {
                    format!("its storage could not be read: {}", error.report())
                })?;
                Ok((database, sequence, created, alarm))
            });
            match opened {
                Ok((database, sequence, created, alarm)) => {
                    object.phase = Phase::Open(Box::new(database));
                    object.committed = sequence;
                    object.acknowledged = sequence;
                    object.alarm = alarm;
                    note(&alarms, object, alarm, false);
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
                database.finish(meta).and_then(|frames| {
                    let Some(frames) = frames else {
                        return Ok(None);
                    };
                    Ok(Some(Commit {
                        class: object.address.class,
                        shard: object.address.shard,
                        generation: meta.generation,
                        key: name.key.clone(),
                        sequence: meta.sequence,
                        page_size: database.page_size(),
                        size_pages: frames.size_pages,
                        pages: frames.pages,
                        alarm_at: database.alarm()?.map(UnixMillis::from_ms),
                    }))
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
            let sockets = Arc::clone(&objects.sockets);
            let Some(object) = objects.table.get_mut(name) else {
                return;
            };
            let failure = object
                .failure
                .take()
                .map(|reason| (reason, mem::take(&mut object.storage_full)));
            if failure.is_none() {
                for (socket, outgoing) in object.settle_gates() {
                    sockets.send(socket, outgoing);
                }
            }
            failure
        };
        if let Some((reason, full)) = failure {
            let cause = if full {
                Cause::Full(reason)
            } else {
                Cause::Reset(reason)
            };
            self.break_object(name, &cause);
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
        object.sending_alarm = commit.alarm_at.map(UnixMillis::as_ms);
        let wakes = self.wakes.clone();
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
            let alarms = objects.alarms.clone();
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
                        if object.sending_alarm != object.alarm {
                            object.alarm = object.sending_alarm;
                            note(&alarms, object, object.alarm, false);
                        }
                    }
                    Ok(acknowledged) => {
                        let error = CommitError::Mismatch {
                            sent: sequence,
                            acknowledged,
                        };
                        object.failure = Some(error.report().to_string());
                    }
                    Err(CommitError::Full(reason)) => {
                        object.failure = Some(reason);
                        object.storage_full = true;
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

    // Runs the object's waiting events, unless its input gate is closed. An
    // event for a newer version, or a deletion, waits until the object is
    // quiet and nothing runs on it, then the object moves on with a new
    // instance.
    fn pump(&mut self, name: &ObjectName) {
        loop {
            let (version, next) = {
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
                let moving = front.version.id != object.version
                    || matches!(front.event, ObjectEvent::Delete);
                let next = if !moving {
                    Next::Run
                } else if object.quiet() {
                    Next::Replace
                } else {
                    Next::Wait
                };
                (object.version.clone(), next)
            };
            let waits = match next {
                Next::Run => false,
                Next::Replace => self.running_on(&version, name),
                Next::Wait => true,
            };
            if waits {
                if let Some(object) = lock(&self.objects).table.get_mut(name) {
                    object.moving.get_or_insert_with(Instant::now);
                }
                return;
            }

            let queued = {
                let mut guard = lock(&self.objects);
                let objects = &mut *guard;
                let incarnation = matches!(next, Next::Replace).then(|| objects.incarnation());
                let Some(object) = objects.table.get_mut(name) else {
                    return;
                };
                if let Some(incarnation) = incarnation
                    && let Some(front) = object.queue.front()
                {
                    let version = mem::replace(&mut object.version, front.version.id.clone());
                    let old = mem::replace(&mut object.incarnation, incarnation);
                    object.moving = None;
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
                event,
                reply,
            } = queued;
            // Its client stopped waiting; it must not run unseen.
            if reply.is_closed() {
                continue;
            }

            let mut alarm = None;
            let dispatch = match event {
                ObjectEvent::Fetch(request) => Dispatch::Fetch(request),
                ObjectEvent::Alarm(run) => {
                    let at = match self.due_alarm(name) {
                        Ok(Some(at)) => at,
                        Ok(None) => {
                            let _ = reply.send(Answer::Completed);
                            continue;
                        }
                        Err(Reset(reason)) => {
                            let _ = reply.send(Answer::Unavailable(reason));
                            continue;
                        }
                    };
                    alarm = Some(AlarmMark {
                        at,
                        last: run.last,
                        wall: address.alarm_wall(),
                    });
                    Dispatch::Alarm {
                        scheduled: at,
                        retry: run.retry,
                    }
                }
                ObjectEvent::Socket { id, closed, event } => {
                    let Some(socket) = closed.or_else(|| lock(&self.objects).sockets.describe(id))
                    else {
                        // It closed after this message came.
                        let _ = reply.send(Answer::Completed);
                        continue;
                    };
                    Dispatch::Socket { socket, event }
                }
                ObjectEvent::Delete => {
                    self.delete(name, reply);
                    continue;
                }
            };
            match durable_event(&address, dispatch, incarnation) {
                Ok(event) => self.run(&version, event, reply, Some((address.name, alarm))),
                Err(error) => {
                    let reason = unencoded(&error);
                    let mut objects = lock(&self.objects);
                    if let Some(object) = objects.table.get_mut(name) {
                        object.failure = Some(reason.clone());
                    }

                    objects.attention.insert(name.clone());
                    let _ = reply.send(Answer::Unavailable(reason));
                }
            }
        }
    }

    // The stored time of the object's alarm when it is due now, which then
    // runs. One not due yet goes back to the schedule at its stored time,
    // and one since cleared runs nothing. An object whose alarm can't be read
    // is reset, and its alarm tried again.
    fn due_alarm(&self, name: &ObjectName) -> Result<Option<u64>, Reset> {
        let mut guard = lock(&self.objects);
        let objects = &mut *guard;
        let alarms = objects.alarms.clone();
        let Some(object) = objects.table.get_mut(name) else {
            return Ok(None);
        };
        if object.running_alarm.is_some() {
            return Ok(None);
        }

        let Phase::Open(database) = &object.phase else {
            return Ok(None);
        };
        let stored = match database.alarm() {
            Ok(Some(stored)) => stored,
            Ok(None) => return Ok(None),
            Err(error) => {
                let reason = unread_alarm(&error);
                object.failure = Some(reason.clone());
                objects.attention.insert(name.clone());
                return Err(Reset(reason));
            }
        };
        if UnixMillis::from_ms(stored) > UnixMillis::now() {
            note(&alarms, object, Some(stored), true);
            return Ok(None);
        }

        object.running_alarm = Some(RunningAlarm {
            at: stored,
            touched: false,
        });
        Ok(Some(stored))
    }

    // Ends a run of the object's alarm. A run that succeeded clears the
    // alarm it ran for, unless the handler set or cleared it, and is answered
    // once that commit is durable, so the schedule never sees it gone before
    // it is; so does the last try of one that failed. Otherwise it is
    // answered as it ended, and runs again.
    pub(crate) fn end_alarm(&mut self, ended: EndedAlarm) {
        let EndedAlarm {
            name,
            at,
            last,
            ok,
            reply,
        } = ended;
        let clearing = {
            let mut guard = lock(&self.objects);
            let objects = &mut *guard;
            let alarms = objects.alarms.clone();
            let Some(object) = objects.table.get_mut(&name) else {
                let _ = reply.send(Answer::Reset("the durable was closed".to_owned()));
                return;
            };
            let touched = object.running_alarm.take().is_some_and(|run| run.touched);
            if touched {
                if let Phase::Open(database) = &object.phase {
                    match database.alarm() {
                        Ok(stored) => note(&alarms, object, stored, true),
                        Err(error) => object.failure = Some(unread_alarm(&error)),
                    }
                }
            } else if ok || last {
                let cleared = objects.with_database(&name, |database| {
                    if database.alarm()? == Some(at) {
                        database.set_alarm(None)?;
                    }
                    Ok(())
                });
                if let Err(error) = cleared {
                    diagnostic::warning!(
                        "capsid-isolate: clearing the alarm of {} failed: {}",
                        name.describe(),
                        error.report()
                    );
                }
            }
            ok || last
        };
        self.finish_turn(true);
        {
            let answer = if ok {
                Answer::Completed
            } else {
                Answer::Failed
            };
            let mut objects = lock(&self.objects);
            match objects.table.get_mut(&name) {
                Some(object) if clearing => object.hold(reply, answer),
                _ => {
                    let _ = reply.send(answer);
                }
            }

            objects.attention.insert(name);
        }

        self.attend();
    }

    // Deletes the object's storage: its database starts again empty, in a
    // commit that carries every page of the new database, so each replica
    // replaces the old one as with any commit, fenced by the shard's
    // generation. Its sockets close, its alarm goes with the database, and
    // the deletion is answered once that commit is durable.
    fn delete(&mut self, name: &ObjectName, reply: oneshot::Sender<Answer>) {
        {
            let mut guard = lock(&self.objects);
            let objects = &mut *guard;
            let sockets = Arc::clone(&objects.sockets);
            let path = objects.address(name).map(|address| objects.path(&address));
            let (Some(path), Some(object)) = (path, objects.table.get_mut(name)) else {
                let _ = reply.send(Answer::Unavailable(format!(
                    "{} closed before it was deleted",
                    name.describe()
                )));
                return;
            };
            object.running_alarm = None;
            // The old database closes before its files go.
            object.phase = Phase::Opening;
            let created =
                discard(&path).and_then(|()| Database::create(&path, object.address.storage_mib));
            match created {
                Ok(database) => {
                    object.phase = Phase::Open(Box::new(database));
                    objects.touched.push(name.clone());
                }
                Err(error) => {
                    object.failure = Some(format!(
                        "its storage could not be deleted: {}",
                        error.report()
                    ));
                }
            }

            sockets.close_object(name, CLOSE_NORMAL, "the durable was deleted");
            objects.attention.insert(name.clone());
        }

        self.finish_turn(true);
        {
            let mut objects = lock(&self.objects);
            if let Some(object) = objects.table.get_mut(name) {
                object.hold(
                    reply,
                    Answer::Response(HttpResponse {
                        status: 200,
                        headers: vec![(
                            "content-type".to_owned(),
                            "text/plain; charset=utf-8".to_owned(),
                        )],
                        body: format!("deleted {}\n", name.describe()).into(),
                    }),
                );
            }
        }

        self.attend();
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

    // Fails what the gates of a broken object hold and closes its database,
    // with what the reset then does without the objects' lock. The object
    // stays while a commit is on its way.
    fn close_broken(&self, name: &ObjectName, cause: &Cause, reason: &str) -> Option<Broken> {
        let mut guard = lock(&self.objects);
        let objects = &mut *guard;
        let alarms = objects.alarms.clone();
        let sockets = Arc::clone(&objects.sockets);
        let object = objects.table.get_mut(name)?;
        object.fail_gates(reason, || cause.answer());
        let opened = !matches!(object.phase, Phase::Opening);
        object.running_alarm = None;
        // The worker holds the alarm of the last acknowledged commit, which
        // the next instance starts from.
        if opened {
            note(&alarms, object, object.alarm, true);
        }

        sockets.close_object(name, CLOSE_ERROR, "the durable was reset");
        let doubtful = matches!(cause, Cause::Reset(_) | Cause::Full(_)) || object.gate_closed();
        // Dropping the database closes it, which rolls back an open
        // transaction, before its files go.
        object.phase = Phase::Broken;
        object.unsent.clear();
        object.exclusive = None;
        let version = object.version.clone();
        let incarnation = object.incarnation;
        let address = object.address.clone();
        let queue = if object.sending.is_some() {
            VecDeque::new()
        } else {
            objects
                .table
                .remove(name)
                .map_or_else(VecDeque::new, |object| object.queue)
        };
        if doubtful {
            kept::remove(&objects.path(&address));
        } else {
            objects.closed(&address);
        }

        Some(Broken {
            version,
            incarnation,
            shard: (address.class, address.shard),
            queue,
            opened,
        })
    }

    // Resets an object: fails what its gates hold and what runs on it, closes
    // its database, and runs its waiting requests again on a new instance.
    fn break_object(&mut self, name: &ObjectName, cause: &Cause) {
        let reason = cause.reason();
        let Some(broken) = self.close_broken(name, cause, &reason) else {
            return;
        };
        let Broken {
            version,
            incarnation,
            shard: (class, shard),
            queue,
            opened,
        } = broken;
        diagnostic::warning!("capsid-isolate: {} was reset: {reason}", name.describe());
        self.meters.reset(class, shard, &name.key, &reason);
        if let Some(isolate) = self.isolates.get(&version) {
            isolate.with_state(|state| {
                let running: Vec<u32> = state
                    .invocations
                    .iter()
                    .filter(|(_, invocation)| invocation.object.as_ref() == Some(name))
                    .map(|(id, _)| *id)
                    .collect();
                for id in running {
                    if let Some(mut current) = state.end(id) {
                        current.reply(cause.answer());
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
                event: queued.event,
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
        self.tell(version, None, evict_event(name, *incarnation));
    }

    // Resets objects whose exclusive section ran too long, breaks off the
    // answers of those that have to move, and evicts those with nothing to do
    // for their class's idle time.
    pub(crate) fn sweep_objects(&mut self, now: Instant) {
        let (overdue, moving, idle) = {
            let objects = lock(&self.objects);
            let mut overdue = Vec::new();
            let mut moving = Vec::new();
            let mut idle = Vec::new();
            for (name, object) in &objects.table {
                if object
                    .moving
                    .is_some_and(|since| now.duration_since(since) >= MOVE_GRACE)
                {
                    moving.push((name.clone(), object.version.clone()));
                }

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
            (overdue, moving, idle)
        };
        for (name, version) in moving {
            let reason = Leaving::MOVED;
            let broken = self.isolates.get(&version).and_then(|isolate| {
                isolate.with_state(|state| state.break_answers(&name, reason.message))
            });
            for id in broken.unwrap_or_default() {
                self.leave(&version, id, reason);
            }
        }

        for name in overdue {
            let reason = format!(
                "its exclusive section ran longer than {} seconds",
                EXCLUSIVE_TIMEOUT.as_secs()
            );
            self.break_object(&name, &Cause::Reset(reason));
        }

        for (name, version) in idle {
            if self.running_on(&version, &name) {
                continue;
            }

            let mut objects = lock(&self.objects);
            if let Some(object) = objects.table.remove(&name) {
                self.forgotten.push(Forgotten {
                    version,
                    name,
                    incarnation: object.incarnation,
                });
                let address = object.address.clone();
                // Closing the database moves its log into the file, which the
                // worker's copy matches.
                drop(object);
                objects.closed(&address);
            }
        }

        self.attend();
    }
}
