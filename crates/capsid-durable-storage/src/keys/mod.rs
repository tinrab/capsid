use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use capsid_core::{len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    durable::{Activity, KeyAlarm},
    private_network::Seat,
    time::UnixMillis,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{KeyName, meters::Meters};

// What the worker saw of one key's sandbox since its last report.
struct Key {
    generation: u64,

    requests: u64,

    open: usize,

    waiting: usize,

    // One request at a time for a serial class.
    turn: Arc<Semaphore>,

    // The alarm its storage holds after the last commit or read, until
    // reported.
    alarm: Option<NotedAlarm>,
}

#[derive(Clone, Copy)]
struct NotedAlarm {
    due_at: Option<UnixMillis>,
}

impl Key {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            requests: 0,
            open: 0,
            waiting: 0,
            turn: Arc::new(Semaphore::new(1)),
            alarm: None,
        }
    }

    fn idle(&self) -> bool {
        self.requests == 0 && self.open == 0 && self.waiting == 0 && self.alarm.is_none()
    }
}

// The requests that reach the durable sandboxes on a worker, counted for the
// leader's idle stops instead of a commit each, the turns of serial ones,
// and the alarms their storage holds.
#[derive(Clone, Default)]
pub struct Keys {
    seen: Arc<Mutex<BTreeMap<KeyName, Key>>>,

    meters: Meters,
}

// A request or a connection to a sandbox, open until dropped; for a serial
// class it holds the key's turn.
pub struct Turn {
    _open: Open,

    _permit: Option<OwnedSemaphorePermit>,
}

struct Open {
    keys: Keys,

    name: KeyName,
}

impl Drop for Open {
    fn drop(&mut self) {
        if let Some(key) = lock(&self.keys.seen).get_mut(&self.name) {
            key.open = key.open.saturating_sub(1);
        }
    }
}

// A request waiting for a serial sandbox's turn, counted until it has it or
// gives up.
struct Waiting<'a> {
    keys: &'a Keys,

    name: &'a KeyName,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(key) = lock(&self.keys.seen).get_mut(self.name) {
            key.waiting = key.waiting.saturating_sub(1);
        }
    }
}

impl Keys {
    // What the worker counted for its shards' meters.
    pub(crate) fn meters(&self) -> &Meters {
        &self.meters
    }

    // Counts a request to the sandbox of `seat`, and for a serial class
    // waits for the key's turn behind at most as many others as the
    // project's ceiling allows.
    pub async fn enter(&self, seat: &Seat) -> Result<Turn> {
        let name = (seat.class, seat.key.clone());
        let turn = {
            let mut keys = lock(&self.seen);
            let key = keys
                .entry(name.clone())
                .or_insert_with(|| Key::new(seat.generation));
            if key.generation != seat.generation {
                key.generation = seat.generation;
                key.requests = 0;
            }

            if seat.serial && len_u64(key.waiting) >= seat.limits.waiting {
                return Err(Error::busy(format!(
                    "{} requests already wait for durable {}/{}",
                    seat.limits.waiting, seat.class, seat.key
                )));
            }

            key.requests += 1;
            key.open += 1;
            if seat.serial {
                key.waiting += 1;
            }
            seat.serial.then(|| Arc::clone(&key.turn))
        };
        if let Some(shard) = seat.shard {
            self.meters.request(seat.class, shard);
        }

        let open = Open {
            keys: self.clone(),
            name,
        };
        let permit = match turn {
            Some(turn) => {
                let _waiting = Waiting {
                    keys: self,
                    name: &open.name,
                };
                Some(turn.acquire_owned().await.map_err(|error| {
                    Error::internal("a durable sandbox's turn closed").with_source(error)
                })?)
            }
            None => None,
        };
        Ok(Turn {
            _open: open,
            _permit: permit,
        })
    }

    // Notes the alarm that the storage of `seat`'s key holds.
    pub fn alarm(&self, seat: &Seat, due_at: Option<UnixMillis>) {
        let mut keys = lock(&self.seen);
        let key = keys
            .entry((seat.class, seat.key.clone()))
            .or_insert_with(|| Key::new(seat.generation));
        key.generation = seat.generation;
        key.alarm = Some(NotedAlarm { due_at });
    }

    // What to tell the leader: each key that had requests since the last
    // report or has a connection open, and the alarms that changed.
    pub fn report(&self) -> (Vec<Activity>, Vec<KeyAlarm>) {
        let mut keys = lock(&self.seen);
        let mut activity = Vec::new();
        let mut alarms = Vec::new();
        for ((class, name), key) in keys.iter_mut() {
            if key.requests > 0 || key.open > 0 {
                activity.push(Activity {
                    class: *class,
                    key: name.clone(),
                    generation: key.generation,
                    requests: key.requests,
                    open: key.open > 0,
                });
            }

            if let Some(noted) = key.alarm.take() {
                alarms.push(KeyAlarm {
                    class: *class,
                    key: name.clone(),
                    generation: key.generation,
                    due_at: noted.due_at,
                });
            }

            key.requests = 0;
        }

        keys.retain(|_, key| !key.idle());
        (activity, alarms)
    }

    // Puts back what a report that failed would have said.
    pub fn restore(&self, activity: &[Activity], alarms: &[KeyAlarm]) {
        let mut keys = lock(&self.seen);
        for seen in activity {
            let key = keys
                .entry((seen.class, seen.key.clone()))
                .or_insert_with(|| Key::new(seen.generation));
            if key.generation == seen.generation {
                key.requests += seen.requests;
            }
        }

        for alarm in alarms {
            let key = keys
                .entry((alarm.class, alarm.key.clone()))
                .or_insert_with(|| Key::new(alarm.generation));
            if key.generation == alarm.generation && key.alarm.is_none() {
                key.alarm = Some(NotedAlarm {
                    due_at: alarm.due_at,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests;
