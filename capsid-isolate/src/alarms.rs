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

use std::collections::HashMap;

use capsid_core::units::SECOND_MS;
use capsid_model::time::UnixMillis;
use capsid_protocol::DurableClassId;

// Retries after a first run that failed.
const MAX_RETRIES: u32 = 6;

// The wait before the first retry, doubled for each one after it.
const RETRY_START_MS: u64 = 2 * SECOND_MS;

// How long an alarm that could not be delivered at all, such as to an
// object whose storage would not open, waits before it is tried again; it
// counts as no retry.
const UNDELIVERED_DELAY_MS: u64 = 2 * SECOND_MS;

pub(crate) type Target = (DurableClassId, String);

// What the executors and the runs of alarms tell the schedule.
#[derive(Debug)]
pub(crate) enum Note {
    // An object's storage holds this alarm now: after an acknowledged
    // commit, when it opens, or, with `changed`, after a handler that set
    // or cleared it.
    Set {
        target: Target,

        at: Option<u64>,

        changed: bool,
    },

    Ran {
        target: Target,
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
    pub(crate) target: Target,

    pub(crate) at: u64,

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
    at: u64,

    // The stored time it was set for, which a retry keeps.
    set: u64,

    retry: u32,

    // Rises with each change from storage, so a run's outcome applies only
    // when nothing changed the alarm while it ran.
    revision: u64,

    running: Option<u64>,
}

#[derive(Debug, Default)]
pub(crate) struct AlarmSchedule {
    entries: HashMap<Target, Entry>,

    revision: u64,
}

impl AlarmSchedule {
    // Takes the alarm an object's storage holds now. The same time again
    // changes nothing, so an object that opens during a retry's wait keeps
    // the wait, unless `changed` says a handler set it while it ran.
    pub(crate) fn set(&mut self, target: Target, at: Option<u64>, changed: bool) {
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
                revision: self.revision,
                running,
            },
        );
    }

    // Takes an alarm from the worker's index, unless an object here has
    // told this host about its alarm since.
    pub(crate) fn listed(&mut self, target: Target, at: u64) {
        if !self.entries.contains_key(&target) {
            self.set(target, Some(at), false);
        }
    }

    // The earliest time an alarm that isn't running is due.
    pub(crate) fn next(&self) -> Option<u64> {
        self.entries
            .values()
            .filter(|entry| entry.running.is_none())
            .map(|entry| entry.at)
            .min()
    }

    // The alarms due at `now`, which are running from then on.
    pub(crate) fn due(&mut self, now: u64) -> Vec<Due> {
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
    pub(crate) fn ran(&mut self, target: &Target, ran: Ran, now: u64) {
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
                entry.at = now.saturating_add(retry_delay_ms(entry.retry));
            }
            Ran::Undelivered => {
                entry.at = now.saturating_add(UNDELIVERED_DELAY_MS);
            }
        }
    }

    // Forgets the alarms whose object `keep` does not take: those of shards
    // the host no longer owns.
    pub(crate) fn retain(&mut self, keep: impl Fn(&Target) -> bool) {
        self.entries.retain(|target, _| keep(target));
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

// The time on the host's clock, as alarms are stored.
pub(crate) fn now_ms() -> u64 {
    UnixMillis::now().as_ms()
}

// The wait before retry `retry`, counted from 1.
fn retry_delay_ms(retry: u32) -> u64 {
    RETRY_START_MS.saturating_mul(1 << retry.saturating_sub(1).min(16))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(key: &str) -> Target {
        (DurableClassId::new(), key.to_owned())
    }

    #[test]
    fn test_an_alarm_is_due_once_and_goes_after_a_run_that_succeeds() {
        let mut schedule = AlarmSchedule::default();
        let room = target("room");
        schedule.set(room.clone(), Some(1_000), false);
        assert_eq!(schedule.next(), Some(1_000));
        assert_eq!(schedule.due(999), Vec::new());
        let due = schedule.due(1_000);
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].at, due[0].retry), (1_000, 0));

        // A running alarm is not due again, and nothing else is next.
        assert_eq!(schedule.due(5_000), Vec::new());
        assert_eq!(schedule.next(), None);
        schedule.ran(&room, Ran::Done, 1_100);
        assert_eq!(schedule.len(), 0);
    }

    #[test]
    fn test_a_failed_run_retries_with_backoff_and_gives_up_after_the_last() {
        let mut schedule = AlarmSchedule::default();
        let room = target("room");
        schedule.set(room.clone(), Some(0), false);
        let mut now = 0;
        let mut waits = Vec::new();
        for retry in 0..=MAX_RETRIES {
            let due = schedule.due(now);
            assert_eq!(due.len(), 1, "retry {retry}");
            assert_eq!(due[0].retry, retry);
            assert_eq!(due[0].at, 0, "a retry keeps the stored time");
            assert_eq!(due[0].last(), retry == MAX_RETRIES);
            schedule.ran(&room, Ran::Failed, now);
            if let Some(next) = schedule.next() {
                waits.push(next - now);
                now = next;
            }
        }
        assert_eq!(waits, vec![2_000, 4_000, 8_000, 16_000, 32_000, 64_000]);
        assert_eq!(schedule.len(), 0);
    }

    #[test]
    fn test_a_change_while_an_alarm_runs_wins_over_its_outcome() {
        let mut schedule = AlarmSchedule::default();
        let room = target("room");
        schedule.set(room.clone(), Some(100), false);
        schedule.due(100);
        // The handler set the next alarm; its commit was acknowledged
        // before the run ended.
        schedule.set(room.clone(), Some(9_000), false);
        schedule.ran(&room, Ran::Done, 200);
        assert_eq!(schedule.next(), Some(9_000));

        // A failed run that set a new alarm starts over at the new time.
        schedule.due(9_000);
        schedule.set(room.clone(), Some(20_000), false);
        schedule.ran(&room, Ran::Failed, 9_100);
        let due = schedule.due(20_000);
        assert_eq!((due[0].at, due[0].retry), (20_000, 0));

        // A handler that sets the time it ran for runs again.
        schedule.due(20_000);
        schedule.set(room.clone(), Some(20_000), true);
        schedule.ran(&room, Ran::Done, 20_050);
        assert_eq!(schedule.next(), Some(20_000));

        // The same time from an object that opens keeps a retry's wait.
        schedule.due(20_000);
        schedule.ran(&room, Ran::Failed, 20_100);
        schedule.set(room.clone(), Some(20_000), false);
        assert_eq!(schedule.next(), Some(22_100));

        // A clear while it runs leaves nothing to retry.
        schedule.due(22_100);
        schedule.set(room.clone(), None, false);
        schedule.ran(&room, Ran::Failed, 20_100);
        assert_eq!(schedule.len(), 0);
    }

    #[test]
    fn test_the_index_does_not_override_what_an_object_said() {
        let mut schedule = AlarmSchedule::default();
        let room = target("room");
        schedule.set(room.clone(), Some(500), false);
        schedule.listed(room.clone(), 100);
        assert_eq!(schedule.next(), Some(500));
        let other = target("other");
        schedule.listed(other.clone(), 100);
        assert_eq!(schedule.next(), Some(100));
        schedule.retain(|target| *target != other);
        assert_eq!(schedule.next(), Some(500));
    }

    #[test]
    fn test_an_undelivered_alarm_is_tried_again_without_counting() {
        let mut schedule = AlarmSchedule::default();
        let room = target("room");
        schedule.set(room.clone(), Some(0), false);
        schedule.due(0);
        schedule.ran(&room, Ran::Undelivered, 10);
        let due = schedule.due(2_010);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].retry, 0);
    }
}
