use std::collections::{BTreeMap, HashMap};

use capsid_core::random::Rng;
use capsid_history::{Answer, Call, Stage};
use capsid_protocol::RequestId;

use crate::contract::{Asked, Extra, Outcome};

// How many keys the clients use at a time, and how many of them half of the
// operations go to.
const KEYS: usize = 20;

const HOT_KEYS: usize = 4;

// The keys of a range, about.
const RANGE_KEYS: usize = 8;

const MAX_LIMIT: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    // Holds one value.
    Value,

    // The same, and is deleted at times. It gets few operations, since a
    // history with deletes takes a search.
    Passing,

    List,
}

struct Key {
    name: String,

    shape: Shape,

    // The operations until another key takes its place.
    left: u64,
}

// The keys that the clients use. Each goes after a while, so that its history
// stays short, and new ones appear in every part of the database.
pub(crate) struct Keys {
    // New for every run, so that no key and no ID of a write was used before.
    prefix: String,

    used: Vec<Key>,

    // Every key of the run, and whether it is a list.
    known: BTreeMap<String, bool>,

    // The value that a version of a key stood for.
    versions: HashMap<(String, String), String>,

    extras: Vec<Extra>,

    random: Rng,
}

// What one client saw last of each key: its value and its version, or that it
// was absent.
#[derive(Default)]
pub(crate) struct Seen(HashMap<String, Option<(String, String)>>);

impl Seen {
    fn last(&self, key: &str) -> Option<(String, String)> {
        self.0.get(key).cloned().flatten()
    }
}

impl Keys {
    pub(crate) fn new(seed: u64, extras: Vec<Extra>) -> Self {
        let mut keys = Self {
            prefix: prefix(),
            used: Vec::new(),
            known: BTreeMap::new(),
            versions: HashMap::new(),
            extras,
            random: Rng::new(seed),
        };
        for index in 0..KEYS {
            let key = keys.fresh(index);
            keys.used.push(key);
        }
        keys
    }

    fn offers(&self, extra: Extra) -> bool {
        self.extras.contains(&extra)
    }

    // The database may still have what a run with the same seed gave it.
    fn unused(&self, random: &mut Rng) -> String {
        format!("{}-{}", self.prefix, text(random))
    }

    fn fresh(&mut self, index: usize) -> Key {
        let shape = if self.offers(Extra::Add) && self.random.chance(30) {
            Shape::List
        } else if self.offers(Extra::Delete) && index >= HOT_KEYS && self.random.chance(25) {
            Shape::Passing
        } else {
            Shape::Value
        };
        let text = text(&mut self.random);
        let name = format!("{}-{text}", self.prefix);
        self.known.insert(name.clone(), shape == Shape::List);
        Key {
            name,
            shape,
            left: match shape {
                Shape::Passing => 40,
                Shape::Value | Shape::List => 100 + self.random.below(200),
            },
        }
    }

    // The next operation of a client that draws from `random`.
    pub(crate) fn next(&mut self, seen: &Seen, random: &mut Rng) -> Asked {
        if self.offers(Extra::Range) && random.chance(10) {
            return self.range(random);
        }

        let index = if random.chance(50) {
            random.index(HOT_KEYS)
        } else {
            random.index(self.used.len())
        };
        let key = &mut self.used[index];
        let (name, shape) = (key.name.clone(), key.shape);
        key.left = key.left.saturating_sub(1);
        if key.left == 0 {
            self.used[index] = self.fresh(index);
        }

        let draw = random.below(100);
        // Half of the writes, since a database that needs these IDs is wrong too.
        let id = (self.offers(Extra::Retry) && random.chance(50)).then(|| self.unused(random));
        match shape {
            Shape::List if draw < 45 => Asked {
                list: true,
                id,
                ..Asked::from(Call::Add {
                    key: name,
                    element: text(random),
                })
            },
            Shape::List => Asked::read(name, true),
            Shape::Passing if draw < 15 => {
                let expected = seen
                    .last(&name)
                    .filter(|_| self.offers(Extra::DeleteIf) && random.chance(50));
                let (from, version) = expected.unzip();
                let call = if from.is_some() {
                    Call::Swap {
                        key: name,
                        from,
                        to: None,
                    }
                } else {
                    Call::Delete { key: name }
                };
                Asked {
                    version,
                    id,
                    ..Asked::from(call)
                }
            }
            _ if draw < 40 => Asked {
                id,
                ..Asked::from(Call::Write {
                    key: name,
                    value: text(random),
                })
            },
            _ if draw < 65 && self.offers(Extra::Swap) => {
                let (from, version) = seen.last(&name).unzip();
                Asked {
                    version,
                    id,
                    ..Asked::from(Call::Swap {
                        key: name,
                        from,
                        to: Some(text(random)),
                    })
                }
            }
            _ => Asked::read(name, false),
        }
    }

    // A few keys next to each other, of which one is in use.
    fn range(&self, random: &mut Rng) -> Asked {
        let names: Vec<_> = self.known.keys().collect();
        let used = &self.used[random.index(self.used.len())].name;
        let place = names.partition_point(|name| *name < used);
        let start = place.saturating_sub(random.index(RANGE_KEYS));
        let end = start + 2 + random.index(RANGE_KEYS - 1);
        Asked::from(Call::Range {
            from: names[start].clone(),
            // The keys are digits behind the prefix, which a letter follows.
            to: names
                .get(end)
                .map_or_else(|| format!("{}-z", self.prefix), |name| (*name).clone()),
            limit: 1 + random.index(usize::try_from(MAX_LIMIT).unwrap_or(1)),
        })
    }

    // Keeps what an answer said about versions, and returns the value that
    // kept a `cas` from taking effect, if it is known.
    pub(crate) fn learn(
        &mut self,
        seen: &mut Seen,
        asked: &Asked,
        outcome: &Outcome,
    ) -> Option<String> {
        let key = asked.call.key().filter(|_| !asked.list)?;
        let written = match &asked.call {
            Call::Write { value, .. } => Some(value.clone()),
            Call::Swap { to, .. } => to.clone(),
            _ => None,
        };
        let value = match (&outcome.answer, outcome.stage == Stage::Ok) {
            (Some(Answer::Value(value)), true) => value.clone(),
            (None, true) => written,
            _ => {
                let version = outcome.version.clone()?;
                let value = self
                    .versions
                    .get(&(key.to_owned(), version.clone()))
                    .cloned()?;
                seen.0
                    .insert(key.to_owned(), Some((value.clone(), version)));
                return Some(value);
            }
        };
        let current = value.zip(outcome.version.clone());
        if let Some((value, version)) = &current {
            self.versions
                .insert((key.to_owned(), version.clone()), value.clone());
        }

        seen.0.insert(key.to_owned(), current);
        None
    }

    pub(crate) fn used(&self, random: &mut Rng) -> String {
        self.used[random.index(self.used.len())].name.clone()
    }

    pub(crate) fn known(&self) -> impl Iterator<Item = (&String, &bool)> {
        self.known.iter()
    }
}

// Eight digits that no run had before.
pub(crate) fn prefix() -> String {
    RequestId::new().to_string().chars().take(8).collect()
}

// Text that says nothing about when it was written.
fn text(random: &mut Rng) -> String {
    format!("{:016x}", random.below(u64::MAX))
}
