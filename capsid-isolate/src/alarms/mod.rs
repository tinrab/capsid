// When this host runs the alarms of the objects of the shards it owns.
//
// An object's alarm is stored in its database, and that is the truth; this
// schedule only says when to look. It learns alarms from the worker's index
// when the host takes a shard, and from each acknowledged commit of an
// object here. It may fire early or for an alarm since cleared, since the
// executor compares it with the stored time before it runs the handler, but
// it never holds an alarm later than the stored one, as workerd keeps its
// scheduler (`src/workerd/io/actor-sqlite.h`).
//
// Delivery is at least once. A handler that fails runs again after 2, 4,
// 8, 16, 32, and 64 seconds, as workerd retries; the stored alarm is cleared
// only by the turn after a run that succeeded, or after the last retry.

use std::{collections::HashMap, time::Duration};

use capsid_core::retry::Backoff;
use capsid_model::time::UnixMillis;
use capsid_protocol::DurableClassId;

// Retries after a first run that failed.
const MAX_RETRIES: u32 = 6;

// The wait before the first retry, doubled for each one after it up to the
// longest.
const RETRY_DELAY: Duration = Duration::from_secs(2);

const MAX_RETRY_DELAY: Duration = Duration::from_secs(64);

// How long an alarm that could not be delivered at all, such as to an
// object whose storage would not open, waits before it is tried again; it
// counts as no retry.
const UNDELIVERED_DELAY: Duration = Duration::from_secs(2);

// An object by its class and its key.
pub(crate) type ObjectKey = (DurableClassId, String);

// What the executors and the runs of alarms tell the schedule.
#[derive(Debug)]
pub(crate) enum Note {
    // An object's storage holds this alarm now: after an acknowledged
    // commit, when it opens, or, with `changed`, after a handler that set
    // or cleared it.
    Set {
        target: ObjectKey,

        at: Option<UnixMillis>,

        changed: bool,
    },

    Ran {
        target: ObjectKey,

        ran: Ran,
    },
}

// What a run of an alarm came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ran {
    // The handler finished, or the alarm was not due after all.
    Done,

    // The handler threw, ran out of time, or reset its object.
    Failed,

    // It never reached the handler.
    Undelivered,
}

// An alarm to run now: its object, the time it was due, and how many runs
// failed before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Due {
    pub(crate) target: ObjectKey,

    pub(crate) at: UnixMillis,

    pub(crate) retry: u32,
}

impl Due {
    // The last try: when it fails, the executor clears the stored alarm.
    pub(crate) fn last(&self) -> bool {
        self.retry >= MAX_RETRIES
    }
}

#[derive(Debug)]
struct Entry {
    // When it is due, or when its next retry is.
    at: UnixMillis,

    // The stored time it was set for, which a retry keeps.
    set: UnixMillis,

    retry: u32,

    backoff: Backoff,

    // Rises with each change from storage, so a run's outcome applies only
    // when nothing changed the alarm while it ran.
    revision: u64,

    running: Option<u64>,
}

#[derive(Debug, Default)]
pub(crate) struct AlarmSchedule {
    entries: HashMap<ObjectKey, Entry>,

    revision: u64,
}

impl AlarmSchedule {
    // Takes the alarm an object's storage holds now. The same time again
    // changes nothing, so an object that opens during a retry's wait keeps
    // the wait, unless `changed` says a handler set it while it ran.
    pub(crate) fn set(&mut self, target: ObjectKey, at: Option<UnixMillis>, changed: bool) {
        let Some(at) = at else {
            self.entries.remove(&target);
            return;
        };
        let running = match self.entries.get(&target) {
            Some(entry) if entry.set == at && !changed => return,
            Some(entry) => entry.running,
            None => None,
        };
        self.revision += 1;
        self.entries.insert(
            target,
            Entry {
                at,
                set: at,
                retry: 0,
                backoff: Backoff::new(RETRY_DELAY, MAX_RETRY_DELAY),
                revision: self.revision,
                running,
            },
        );
    }

    // Takes an alarm from the worker's index, unless an object here has
    // told this host about its alarm since.
    pub(crate) fn listed(&mut self, target: ObjectKey, at: UnixMillis) {
        if !self.entries.contains_key(&target) {
            self.set(target, Some(at), false);
        }
    }

    // The earliest time an alarm that isn't running is due.
    pub(crate) fn next(&self) -> Option<UnixMillis> {
        self.entries
            .values()
            .filter(|entry| entry.running.is_none())
            .map(|entry| entry.at)
            .min()
    }

    // The alarms due at `now`, which are running from then on.
    pub(crate) fn due(&mut self, now: UnixMillis) -> Vec<Due> {
        let mut due = Vec::new();
        for (target, entry) in &mut self.entries {
            if entry.running.is_none() && entry.at <= now {
                entry.running = Some(entry.revision);
                due.push(Due {
                    target: target.clone(),
                    at: entry.set,
                    retry: entry.retry,
                });
            }
        }
        due
    }

    // Takes what a run came to at `now`. An alarm that storage changed
    // while it ran keeps the new time; one that failed waits for its next
    // retry, or goes after the last, since the executor then cleared it.
    pub(crate) fn ran(&mut self, target: &ObjectKey, ran: Ran, now: UnixMillis) {
        let Some(entry) = self.entries.get_mut(target) else {
            return;
        };
        let Some(started) = entry.running.take() else {
            return;
        };
        if entry.revision != started {
            return;
        }

        match ran {
            Ran::Done => {
                self.entries.remove(target);
            }
            Ran::Failed if entry.retry >= MAX_RETRIES => {
                self.entries.remove(target);
            }
            Ran::Failed => {
                entry.retry += 1;
                entry.at = now + entry.backoff.next();
            }
            Ran::Undelivered => {
                entry.at = now + UNDELIVERED_DELAY;
            }
        }
    }

    // Forgets the alarms whose object `keep` does not take: those of shards
    // the host no longer owns.
    pub(crate) fn retain(&mut self, keep: impl Fn(&ObjectKey) -> bool) {
        self.entries.retain(|target, _| keep(target));
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests;
