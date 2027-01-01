use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Bound,
};

use crate::{
    event::{Action, Contradiction, Event},
    growth,
    history::{Answer, Call, Disturbance, History, Operation, Outcome, Page},
    register,
    report::{Counts, Kind, Model, Report, Verdict, Violation},
    search::{self, Searched},
};

// What happened to one key.
#[derive(Default)]
struct Key<'h> {
    events: Vec<Event<'h>>,

    // The writes that the database refused, by their values.
    refused: HashMap<&'h str, usize>,

    grows: bool,

    deleted: bool,
}

type Keys<'h> = BTreeMap<&'h str, Key<'h>>;

// Checks that every key is linearizable: that the operations on it have an
// order in which each falls between its start and its end and gets the answer
// that it got. If all keys are, so is the whole history. A range counts as a
// read of each of its keys, so a range that mixes two moments isn't found.
pub fn check(history: &History, model: Model) -> Report {
    let mut keys = Keys::new();
    let mut pages = Vec::new();
    for (index, operation) in history.operations.iter().enumerate() {
        match (&operation.call, &operation.outcome) {
            (
                Call::Range { from, to, limit },
                Outcome::Ok {
                    answer: Some(Answer::Page(page)),
                },
            ) => pages.push((index, from.as_str(), to.as_str(), *limit, page)),
            (call, _) => {
                if let Some(key) = call.key() {
                    keys.entry(key).or_default().record(index, operation);
                }
            }
        }
    }

    let mut found = Found {
        history,
        violations: BTreeMap::new(),
    };
    for (index, from, to, limit, page) in pages {
        if in_order(page, from, to, limit) {
            read_page(&mut keys, index, &history.operations[index], from, to, page);
        } else {
            found.add(
                None,
                Contradiction {
                    kind: Kind::BadPage,
                    operations: vec![index],
                },
            );
        }
    }

    let mut undecided = Vec::new();
    for (name, key) in &keys {
        match key.check(model) {
            Searched::Explained => {}
            Searched::Contradicted(contradiction) => found.add(Some(name), contradiction),
            Searched::GaveUp => undecided.push((*name).to_owned()),
        }
    }

    let operations = count(history);
    let violations: Vec<_> = found.violations.into_values().collect();
    Report {
        model,
        verdict: if !violations.is_empty() {
            Verdict::Violation
        } else if !undecided.is_empty() || operations.ok == 0 {
            Verdict::Inconclusive
        } else {
            Verdict::Pass
        },
        operations,
        keys: keys.len(),
        violations,
        undecided,
    }
}

impl<'h> Key<'h> {
    fn record(&mut self, index: usize, operation: &'h Operation) {
        let action = match (&operation.call, &operation.outcome) {
            (call, Outcome::Refused { current }) => {
                if let Some(value) = call.written() {
                    self.refused.insert(value, index);
                }

                let Some(current) = current else {
                    return;
                };
                Action::Read(Some(current))
            }
            (
                Call::Read { .. },
                Outcome::Ok {
                    answer: Some(Answer::Elements(elements)),
                },
            ) => {
                self.grows = true;
                Action::ReadAll(elements)
            }
            (
                Call::Read { .. },
                Outcome::Ok {
                    answer: Some(Answer::Value(value)),
                },
            ) => Action::Read(value.as_deref()),
            // A read without an answer says nothing.
            (Call::Read { .. } | Call::Range { .. }, _) => return,
            (Call::Write { value, .. }, _) => Action::Write(value),
            (Call::Swap { from, to, .. }, _) => {
                self.deleted |= to.is_none();
                Action::Swap {
                    from: from.as_deref(),
                    to: to.as_deref(),
                }
            }
            (Call::Delete { .. }, _) => {
                self.deleted = true;
                Action::Delete
            }
            (Call::Add { element, .. }, _) => {
                self.grows = true;
                Action::Add(element)
            }
        };
        self.events
            .push(Event::new(index, action, operation.start, operation.end));
    }

    fn check(&self, model: Model) -> Searched {
        if self.grows || model == Model::Set {
            return decided(growth::check(
                &self.events,
                &self.refused,
                model == Model::Kv,
            ));
        }

        if !self.deleted {
            return decided(register::check(&self.events, &self.refused));
        }

        // What contradicts itself without the deletes does so with them, and
        // this finds it without a search.
        let without: Vec<_> = self
            .events
            .iter()
            .filter_map(|event| {
                let action = match event.action {
                    // One that deletes saw the value, if it happened.
                    Action::Swap { from, to: None } if event.known() && from.is_some() => {
                        Action::Read(from)
                    }
                    Action::Delete | Action::Read(None) | Action::Swap { to: None, .. } => {
                        return None;
                    }
                    Action::Swap {
                        from: None,
                        to: Some(to),
                    } => Action::Write(to),
                    action => action,
                };
                Some(Event { action, ..*event })
            })
            .collect();
        match register::check(&without, &self.refused) {
            Ok(()) => search::check(&self.events),
            Err(contradiction) => Searched::Contradicted(contradiction),
        }
    }
}

fn decided(result: Result<(), Contradiction>) -> Searched {
    match result {
        Ok(()) => Searched::Explained,
        Err(contradiction) => Searched::Contradicted(contradiction),
    }
}

fn in_order(page: &Page, from: &str, to: &str, limit: usize) -> bool {
    let keys: Vec<_> = page
        .items
        .iter()
        .map(|item| item.key.as_str())
        .chain(page.next.as_deref())
        .collect();
    page.items.len() <= limit
        && keys.is_sorted_by(|one, next| one < next)
        && keys.iter().all(|key| (from..to).contains(key))
}

// Reads each key that the page covers, also those that it says are absent.
fn read_page<'h>(
    keys: &mut Keys<'h>,
    index: usize,
    operation: &'h Operation,
    from: &'h str,
    to: &'h str,
    page: &'h Page,
) {
    let mut there: HashMap<&str, &str> = page
        .items
        .iter()
        .map(|item| (item.key.as_str(), item.value.as_str()))
        .collect();
    let read = |key: &mut Key<'h>, value| {
        if !key.grows {
            let action = Action::Read(value);
            key.events
                .push(Event::new(index, action, operation.start, operation.end));
        }
    };
    let end = page.next.as_deref().unwrap_or(to);
    if from < end {
        for (name, key) in keys.range_mut::<str, _>((Bound::Included(from), Bound::Excluded(end))) {
            read(key, there.remove(name));
        }
    }
    for (name, value) in there {
        read(keys.entry(name).or_default(), Some(value));
    }
}

fn count(history: &History) -> Counts {
    let mut counts = Counts::default();
    for operation in &history.operations {
        match operation.outcome {
            Outcome::Ok { .. } => counts.ok += 1,
            Outcome::Refused { .. } => counts.refused += 1,
            Outcome::Unknown => counts.unknown += 1,
        }
    }
    counts
}

struct Found<'h> {
    history: &'h History,

    violations: BTreeMap<Kind, Violation>,
}

impl Found<'_> {
    fn add(&mut self, key: Option<&str>, contradiction: Contradiction) {
        let Contradiction {
            mut kind,
            operations: indices,
        } = contradiction;
        let mut seen = HashSet::new();
        let mut operations: Vec<_> = indices
            .into_iter()
            .filter(|index| seen.insert(*index))
            .map(|index| self.history.operations[index].clone())
            .collect();
        operations.sort_by_key(|operation| operation.start);
        if kind == Kind::LostWrite
            && operations
                .last()
                .is_some_and(|operation| matches!(operation.call, Call::Range { .. }))
        {
            kind = Kind::MissingKey;
        }

        let steps = self.during(&operations);
        self.violations
            .entry(kind)
            .and_modify(|violation| violation.count += 1)
            .or_insert_with(|| Violation {
                kind,
                key: key.map(str::to_owned),
                count: 1,
                operations,
                steps,
            });
    }

    fn during(&self, operations: &[Operation]) -> Vec<Disturbance> {
        let start = operations.first().map_or(0, |operation| operation.start);
        let end = operations
            .iter()
            .map(|operation| operation.end.unwrap_or(operation.start))
            .max()
            .unwrap_or(start);
        self.history
            .disturbances
            .iter()
            .filter(|disturbance| {
                disturbance.start <= end && disturbance.stop.is_none_or(|stop| stop >= start)
            })
            .cloned()
            .collect()
    }
}
