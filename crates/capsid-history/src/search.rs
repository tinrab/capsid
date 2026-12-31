// The check of a key that was deleted. It is absent after each delete, so a
// read that found nothing doesn't say which delete it saw, and the order has
// to be searched for. The search is Wing and Gong's, with Lowe's memory of the
// operations already placed and the value they left.

use std::{collections::HashSet, iter};

use crate::{
    event::{Action, Contradiction, Event},
    report::Kind,
};

// Steps before the search gives up, and before it stops to shorten what it
// found.
const MAX_STATES: usize = 300_000;

const MAX_SHORTENING_STATES: usize = 3_000_000;

const SHORTENING_ROUNDS: usize = 4;

pub(crate) enum Searched {
    Explained,
    Contradicted(Contradiction),
    GaveUp,
}

// The remaining calls and returns, as a list in the order of their times.
struct Timeline {
    marks: Vec<Mark>,

    // The marks after and before each, with one more for both ends.
    next: Vec<usize>,

    previous: Vec<usize>,
}

struct Mark {
    event: usize,

    // The mark of the event's return, for a call.
    back: Option<usize>,
}

struct Budget(usize);

pub(crate) fn check(events: &[Event<'_>]) -> Searched {
    let mut kept: Vec<_> = events
        .iter()
        .filter(|event| event.known() || seen(events, event))
        .collect();
    let mut budget = Budget(MAX_STATES);
    match explained(&kept, &mut budget) {
        Some(true) => return Searched::Explained,
        None => return Searched::GaveUp,
        Some(false) => {}
    }

    // Leaves out what isn't needed for a contradiction. Later rounds find
    // what the operations left out in the first one had kept.
    let mut budget = Budget(MAX_SHORTENING_STATES);
    let mut deletes = Vec::new();
    for event in events.iter().cycle().take(events.len() * SHORTENING_ROUNDS) {
        let rest: Vec<_> = kept
            .iter()
            .copied()
            .filter(|other| !goes_with(event, other))
            .collect();
        let removes = matches!(event.action, Action::Delete);
        if rest.len() < kept.len()
            && !deletes
                .iter()
                .chain([&event])
                .any(|other| needed(other, &rest))
            && explained(&rest, &mut budget) == Some(false)
        {
            kept = rest;
            deletes.extend(removes.then_some(event));
        }
    }
    Searched::Contradicted(Contradiction::new(Kind::NoOrder, kept))
}

fn seen(events: &[Event<'_>], event: &Event<'_>) -> bool {
    match event.written() {
        None => true,
        Some(value) => events.iter().any(|other| match other.action {
            Action::Read(read) => read == Some(value),
            Action::Swap { from, .. } => from == Some(value),
            _ => false,
        }),
    }
}

// Whether `other` has to be left out with `event`: a value goes with its write
// and all its reads.
fn goes_with(event: &Event<'_>, other: &Event<'_>) -> bool {
    match (event.written(), event.action) {
        (Some(value), _) => other.written() == Some(value) || other.reads(value),
        (None, Action::Read(Some(_))) => false,
        (None, _) => event.operation == other.operation,
    }
}

// Whether other operations could be explained only with `event`.
fn needed(event: &Event<'_>, kept: &[&Event<'_>]) -> bool {
    if let Some(value) = event.written() {
        return kept.iter().any(
            |other| matches!(other.action, Action::Swap { from: Some(from), .. } if from == value),
        );
    }

    // What found nothing after a write saw another delete than one before it.
    matches!(event.action, Action::Delete)
        && kept
            .iter()
            .filter(|other| {
                matches!(
                    other.action,
                    Action::Read(None) | Action::Swap { from: None, .. }
                )
            })
            .any(|absent| {
                event.start <= absent.end
                    && !kept.iter().any(|write| {
                        write.written().is_some()
                            && event.end < write.start
                            && write.end < absent.start
                    })
            })
}

// Whether some order explains the events; nothing once the budget is spent.
fn explained(events: &[&Event<'_>], budget: &mut Budget) -> Option<bool> {
    let mut timeline = Timeline::new(events);
    let end = timeline.end();
    let mut visited = HashSet::new();
    let mut placed = vec![0_u64; events.len().div_ceil(64)];
    let mut undo = Vec::new();
    let mut value: Option<&str> = None;
    let mut at = timeline.next[end];
    // What nobody knows of may never have happened, so it can stay left over.
    let mut left = events.iter().filter(|event| event.known()).count();
    while left > 0 {
        let Mark { event, back } = timeline.marks[at];
        let Some(back) = back else {
            // An operation returned before any order could place it.
            let Some((mark, before)) = undo.pop() else {
                return Some(false);
            };
            let Mark { event, back } = timeline.marks[mark];
            timeline.put_back(mark, back.unwrap_or(mark));
            placed[event / 64] &= !(1 << (event % 64));
            left += usize::from(events[event].known());
            value = before;
            at = timeline.next[mark];
            continue;
        };
        let mut after = value;
        if events[event].apply(&mut after) {
            placed[event / 64] |= 1 << (event % 64);
            if visited.insert((placed.clone(), after)) {
                budget.0 = budget.0.checked_sub(1)?;
                undo.push((at, value));
                left -= usize::from(events[event].known());
                value = after;
                timeline.take_out(at, back);
                at = timeline.next[end];
                continue;
            }

            placed[event / 64] &= !(1 << (event % 64));
        }

        at = timeline.next[at];
    }
    Some(true)
}

impl<'h> Event<'h> {
    fn reads(&self, value: &str) -> bool {
        matches!(self.action, Action::Read(Some(read)) if read == value)
    }

    // Changes the key's value, unless the event can't happen while it has this
    // one.
    fn apply(&self, value: &mut Option<&'h str>) -> bool {
        match self.action {
            Action::Write(written) => *value = Some(written),
            Action::Delete => *value = None,
            Action::Swap { from, to } if from == *value => *value = Some(to),
            Action::Read(read) if read == *value => {}
            _ => return false,
        }
        true
    }
}

impl Timeline {
    fn new(events: &[&Event<'_>]) -> Self {
        let mut times: Vec<_> = events
            .iter()
            .enumerate()
            .flat_map(|(index, event)| [(event.start, false, index), (event.end, true, index)])
            .collect();
        // At one time a call comes first, so that the two overlap.
        times.sort_unstable();
        let mut returns = vec![0; events.len()];
        for (mark, (_, returned, event)) in times.iter().enumerate() {
            if *returned {
                returns[*event] = mark;
            }
        }

        let end = times.len();
        Self {
            marks: times
                .into_iter()
                .map(|(_, returned, event)| Mark {
                    event,
                    back: (!returned).then(|| returns[event]),
                })
                .collect(),
            next: (1..=end).chain([0]).collect(),
            previous: iter::once(end).chain(0..end).collect(),
        }
    }

    fn end(&self) -> usize {
        self.marks.len()
    }

    fn take_out(&mut self, call: usize, back: usize) {
        for mark in [call, back] {
            let (previous, next) = (self.previous[mark], self.next[mark]);
            self.next[previous] = next;
            self.previous[next] = previous;
        }
    }

    fn put_back(&mut self, call: usize, back: usize) {
        for mark in [back, call] {
            let (previous, next) = (self.previous[mark], self.next[mark]);
            self.next[previous] = mark;
            self.previous[next] = mark;
        }
    }
}
