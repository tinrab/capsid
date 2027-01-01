// Visits every state that splits of a ledger can lead to, in any order of what
// programs, sequencers, and the leader do, up to a few shards, claims, and writes.
// The leader removes what `fate` says by reports that may be old, or by a state
// from before that a restore brought back.

use std::collections::{BTreeMap, HashSet};

use capsid_core::testing::Result;
use capsid_model::ledger::Parent;

use super::{Fate, Place, fate};

const MAX_SHARDS: usize = 4;

// Of the first shard and of those that follow another one.
const MAX_CLAIMS: [u8; 2] = [2, 1];

// Both keys, one bit each.
const KEYS: u8 = 0b11;

const WRITTEN_KEY: u8 = 0b01;

// Without any of these, the search finds a key that nobody or two shards serve, or
// a lost write.
#[derive(Debug, Clone, Copy)]
struct Rules {
    // An end names only shards that were made at its own epoch.
    same_epoch: bool,

    // A shard ends once it has a snapshot of its own.
    own_snapshot: bool,

    // A shard is needed until its successors have snapshots of their own.
    saved_successors: bool,

    // The leader doesn't take the successors that it hears of for all of them.
    whole_ends: bool,
}

const RULES: Rules = Rules {
    same_epoch: true,
    own_snapshot: true,
    saved_successors: true,
    whole_ends: true,
};

// Sets of shards are bits by their numbers, and so are sets of keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Log {
    keys: u8,

    parent: Option<(u8, u8)>,

    claims: u8,

    // What its last claim or end made it.
    epoch: u8,

    successors: Option<u8>,

    // It has the write, or its snapshot does.
    written: bool,

    saved: bool,

    removed: bool,

    // Its worker heard from the leader that its parent ended.
    told: bool,

    row: Option<Row>,
}

// What the leader has of a shard.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Row {
    opened: bool,

    epoch: u8,

    successors: Option<u8>,

    saved: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    logs: Vec<Log>,

    acknowledged: bool,

    restored: bool,
}

fn members(set: u8) -> impl Iterator<Item = u8> {
    (0..8).filter(move |index| set & (1 << index) != 0)
}

impl Log {
    fn new(keys: u8, parent: Option<(u8, u8)>) -> Self {
        Self {
            keys,
            parent,
            claims: 0,
            epoch: 0,
            successors: None,
            written: false,
            saved: false,
            removed: false,
            told: false,
            row: Some(Row::default()),
        }
    }

    fn is_current(&self) -> bool {
        !self.removed && self.successors.is_none()
    }
}

impl State {
    fn start() -> Self {
        Self {
            logs: vec![Log::new(KEYS, None)],
            acknowledged: false,
            restored: false,
        }
    }

    fn numbers(&self) -> impl Iterator<Item = u8> {
        (0..).take(self.logs.len())
    }

    fn with(&self, number: u8, change: impl FnOnce(&mut Log)) -> Self {
        let mut next = self.clone();
        change(&mut next.logs[usize::from(number)]);
        next
    }

    fn is_open(&self, number: u8) -> bool {
        let log = &self.logs[usize::from(number)];
        let named = |parent: u8| {
            let ahead = &self.logs[usize::from(parent)];
            !ahead.removed && ahead.successors.is_some_and(|set| set & (1 << number) != 0)
        };
        log.saved || log.told || log.parent.is_none_or(|(parent, _)| named(parent))
    }

    // Whether a program finds the write in a shard, or none if one is gone that it
    // needs for that.
    fn read(&self, number: u8) -> Option<bool> {
        let log = &self.logs[usize::from(number)];
        if log.removed {
            return None;
        }

        match log.parent.filter(|_| !log.saved) {
            Some((parent, _)) => {
                let before = self.read(parent)?;
                Some(log.written || before && log.keys & WRITTEN_KEY != 0)
            }
            None => Some(log.written),
        }
    }

    fn violation(&self) -> Option<String> {
        for key in [0b01, 0b10] {
            let serving: Vec<u8> = self
                .numbers()
                .filter(|number| {
                    let log = &self.logs[usize::from(*number)];
                    log.keys & key != 0 && log.is_current() && self.is_open(*number)
                })
                .collect();
            let [number] = serving[..] else {
                return Some(format!("shards {serving:?} take writes of key {key}"));
            };
            let Some(found) = self.read(number) else {
                return Some(format!("shard {number} lacks one before it"));
            };
            if self.acknowledged && key == WRITTEN_KEY && !found {
                return Some(format!("shard {number} lost the write"));
            }
        }
        None
    }

    // Everything that can happen next.
    fn steps(&self, rules: Rules) -> Vec<(String, Self)> {
        let mut steps = Vec::new();
        for (number, log) in self.numbers().zip(&self.logs) {
            if log.is_current() {
                self.program_steps(number, rules, &mut steps);
            }

            if let Some(row) = log.row.filter(|_| !log.removed) {
                steps.push((format!("the leader hears of {number}"), self.report(number)));
                if row.opened {
                    let told = self.with(number, |log| log.told = true);
                    steps.push((format!("{number} hears from the leader"), told));
                }
            }
        }

        for number in self.unneeded(rules) {
            let removed = self.with(number, |log| {
                *log = Log {
                    removed: true,
                    row: None,
                    ..Log::new(log.keys, log.parent)
                };
            });
            steps.push((format!("the leader removes {number}"), removed));
        }

        if !self.restored {
            for keeps_removed in [false, true] {
                steps.push((
                    "the leader is restored".to_owned(),
                    self.restore(rules, keeps_removed),
                ));
            }
        }
        steps
    }

    fn program_steps(&self, number: u8, rules: Rules, steps: &mut Vec<(String, Self)>) {
        let log = &self.logs[usize::from(number)];
        if log.claims < MAX_CLAIMS[usize::from(log.parent.is_some())] {
            let claimed = self.with(number, |log| {
                log.claims += 1;
                log.epoch += 1;
            });
            steps.push((format!("a program claims {number}"), claimed));
        }

        if log.epoch == 0 {
            return;
        }

        if self.is_open(number) {
            // The keys are alike, so a write of one shows it all.
            if log.keys & WRITTEN_KEY != 0 && !self.acknowledged {
                let mut written = self.with(number, |log| log.written = true);
                written.acknowledged = true;
                steps.push((format!("a write to {number}"), written));
            }

            if log.parent.is_some()
                && !log.saved
                && let Some(found) = self.read(number)
            {
                let saved = self.with(number, |log| {
                    log.saved = true;
                    log.written = found;
                });
                steps.push((format!("a snapshot of {number}"), saved));
            }
        }

        // One shard for each key, or one for all.
        let each: Vec<u8> = members(log.keys).map(|key| 1 << key).collect();
        for keys in [each, vec![log.keys]] {
            if log.row.is_none() || self.logs.len() + keys.len() > MAX_SHARDS {
                continue;
            }

            let mut split = self.clone();
            let parent = Some((number, log.epoch));
            split
                .logs
                .extend(keys.iter().map(|keys| Log::new(*keys, parent)));
            steps.push((format!("{} follow {number}", keys.len()), split));
        }

        if log.parent.is_some() && !log.saved && rules.own_snapshot {
            return;
        }

        for successors in 0..1 << self.logs.len() {
            // Those that were made for it, with each of its keys once.
            let keys = members(successors).try_fold(0, |keys, child| {
                let child = &self.logs[usize::from(child)];
                let made = child.parent.is_some_and(|(parent, epoch)| {
                    parent == number && (epoch == log.epoch || !rules.same_epoch)
                });
                (made && keys & child.keys == 0).then_some(keys | child.keys)
            });
            if keys != Some(log.keys) {
                continue;
            }

            let ended = self.with(number, |log| {
                log.epoch += 1;
                log.successors = Some(successors);
            });
            let named: Vec<u8> = members(successors).collect();
            steps.push((format!("{number} ends with {named:?}"), ended));
        }
    }

    fn report(&self, number: u8) -> Self {
        let log = self.logs[usize::from(number)];
        let mut next = self.with(number, |log| {
            if let Some(row) = &mut log.row {
                row.epoch = log.epoch;
                row.saved |= log.saved;
                row.successors = log.successors.or(row.successors);
            }
        });
        for successor in members(log.successors.unwrap_or_default()) {
            if let Some(row) = &mut next.logs[usize::from(successor)].row {
                row.opened = true;
            }
        }
        next
    }

    // The leader has a state from before the splits. It learns from workers which
    // shards there are, and from those that opened that their parents ended.
    fn restore(&self, rules: Rules, keeps_removed: bool) -> Self {
        let mut next = self.clone();
        next.restored = true;
        for log in &mut next.logs {
            log.row = (keeps_removed || !log.removed).then_some(Row {
                opened: log.told && !log.removed,
                ..Row::default()
            });
        }

        if !rules.whole_ends {
            for (number, log) in self.numbers().zip(&self.logs).filter(|(_, log)| log.told) {
                if let Some((parent, _)) = log.parent
                    && let Some(row) = &mut next.logs[usize::from(parent)].row
                {
                    *row.successors.get_or_insert(0) |= 1 << number;
                }
            }
        }
        next
    }

    fn unneeded(&self, rules: Rules) -> Vec<u8> {
        let successors: Vec<Option<Vec<u32>>> = self
            .logs
            .iter()
            .map(|log| {
                let named = log.row?.successors?;
                Some(members(named).map(u32::from).collect())
            })
            .collect();
        let places: BTreeMap<u32, Place<'_>> = self
            .numbers()
            .zip(self.logs.iter().zip(&successors))
            .filter_map(|(number, (log, successors))| {
                let row = log.row?;
                let place = Place {
                    parent: log.parent.map(|(shard, epoch)| Parent {
                        shard: shard.into(),
                        epoch: epoch.into(),
                    }),
                    opened: row.opened,
                    epoch: row.epoch.into(),
                    successors: successors.as_deref(),
                    saved: row.saved || !rules.saved_successors,
                };
                Some((u32::from(number), place))
            })
            .collect();
        self.numbers()
            .filter(|number| fate(u32::from(*number), &places) != Fate::Stays)
            .collect()
    }
}

struct Found {
    removals: usize,

    violation: Option<String>,
}

fn search(rules: Rules) -> Found {
    let start = State::start();
    let mut seen = HashSet::from([start.clone()]);
    let mut layer = vec![(start, String::new())];
    let mut removals = 0;
    while !layer.is_empty() {
        let mut next = Vec::new();
        for (state, path) in &layer {
            for (step, after) in state.steps(rules) {
                if !seen.insert(after.clone()) {
                    continue;
                }

                removals += usize::from(step.starts_with("the leader removes"));
                let path = format!("{path}\n{step}");
                if let Some(violation) = after.violation() {
                    return Found {
                        removals,
                        violation: Some(format!("{violation} after:{path}")),
                    };
                }
                next.push((after, path));
            }
        }
        layer = next;
    }
    Found {
        removals,
        violation: None,
    }
}

#[test]
fn test_no_order_of_splits_and_removals_loses_a_key_or_a_write() -> Result {
    let found = search(RULES);
    if let Some(violation) = found.violation {
        return Err(violation.into());
    }
    assert!(found.removals > 10_000, "{}", found.removals);

    for weakened in [
        Rules {
            same_epoch: false,
            ..RULES
        },
        Rules {
            own_snapshot: false,
            ..RULES
        },
        Rules {
            saved_successors: false,
            ..RULES
        },
        Rules {
            whole_ends: false,
            ..RULES
        },
    ] {
        let found = search(weakened);
        assert!(found.violation.is_some(), "{weakened:?}");
    }
    Ok(())
}
