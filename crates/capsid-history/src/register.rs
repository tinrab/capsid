// The check of a key that holds one value. Each value is written once, so a
// read says which write it saw, and no search is needed: the operations on one
// value form a group, a `cas` puts its group right behind that of the value it
// replaced, and such a chain of groups is one block, which nothing splits.
// Two blocks contradict each other if something in each was over before
// something in the other began. For blocks without a `cas`, this is Gibbons
// and Korach's algorithm.

use std::{
    collections::{HashMap, HashSet},
    mem,
};

use crate::{
    chain,
    event::{Action, Contradiction, Event},
    report::Kind,
};

struct Group<'e, 'h> {
    write: &'e Event<'h>,

    reads: Vec<&'e Event<'h>>,

    // The `cas` that replaced the value.
    swap: Option<&'e Event<'h>>,
}

struct Block<'e, 'h> {
    // What was over first, and what began last.
    first: &'e Event<'h>,

    last: &'e Event<'h>,
}

type Groups<'e, 'h> = HashMap<Option<&'h str>, Group<'e, 'h>>;

impl<'e, 'h> Group<'e, 'h> {
    fn new(write: &'e Event<'h>) -> Self {
        Self {
            write,
            reads: Vec::new(),
            swap: None,
        }
    }
}

// Takes no deletes, after which a key is absent once more.
pub(crate) fn check<'h>(
    events: &[Event<'h>],
    refused: &HashMap<&'h str, usize>,
) -> Result<(), Contradiction> {
    let absence = Event::absence();
    let groups = group(events, &absence, refused)?;
    let mut blocks = Vec::new();
    let mut chained = HashSet::new();
    for (value, group) in &groups {
        if matches!(group.write.action, Action::Swap { .. }) {
            continue;
        }

        let mut layers = Vec::new();
        let mut next = Some((*value, group));
        while let Some((value, group)) = next {
            chained.insert(value);
            layers.push(vec![group.write]);
            layers.push(group.reads.clone());
            next = group
                .swap
                .and_then(Event::written)
                .and_then(|to| groups.get_key_value(&Some(to)))
                .map(|(value, group)| (*value, group));
        }

        blocks.push(block(&layers)?);
    }

    let circular: Vec<_> = groups
        .iter()
        .filter(|(value, _)| !chained.contains(*value))
        .map(|(_, group)| group.write)
        .collect();
    if !circular.is_empty() {
        return Err(Contradiction::new(Kind::NoOrder, circular));
    }

    compare(blocks)
}

fn group<'e, 'h>(
    events: &'e [Event<'h>],
    absence: &'e Event<'h>,
    refused: &HashMap<&'h str, usize>,
) -> Result<Groups<'e, 'h>, Contradiction> {
    // Any order can leave out a write that nobody knows of and nobody saw.
    let observed = observed(events);
    let live = |event: &&Event<'h>| {
        event.known()
            || event
                .written()
                .is_some_and(|value| observed.contains(value))
    };
    let mut groups = HashMap::from([(None, Group::new(absence))]);
    for event in events.iter().filter(live) {
        if let Some(value) = event.written() {
            groups.insert(Some(value), Group::new(event));
        }
    }

    for event in events.iter().filter(live) {
        let (Action::Read(value) | Action::Swap { from: value, .. }) = event.action else {
            continue;
        };
        let Some(group) = groups.get_mut(&value) else {
            return Err(Contradiction::unexplained(
                event,
                value.unwrap_or_default(),
                refused,
            ));
        };
        if matches!(event.action, Action::Read(_)) {
            group.reads.push(event);
        } else if let Some(other) = group.swap.replace(event) {
            return Err(Contradiction::new(Kind::DoubleSwap, [other, event]));
        }
    }
    Ok(groups)
}

fn observed<'h>(events: &[Event<'h>]) -> HashSet<&'h str> {
    let mut observed = HashSet::new();
    let mut unknown = HashMap::new();
    let mut found = Vec::new();
    for event in events {
        match event.action {
            Action::Read(value) => found.extend(value),
            Action::Swap { from, .. } if event.known() => found.extend(from),
            Action::Swap { from, to: Some(to) } => {
                unknown.insert(to, from);
            }
            _ => {}
        }
    }

    // Seeing the value of a `cas` also shows the value it replaced.
    while !found.is_empty() {
        for value in mem::take(&mut found) {
            if observed.insert(value) {
                found.extend(unknown.get(value).copied().flatten());
            }
        }
    }
    observed
}

fn block<'e, 'h>(layers: &[Vec<&'e Event<'h>>]) -> Result<Block<'e, 'h>, Contradiction> {
    if let Some((before, after)) = chain::contradiction(layers) {
        let kind = if before.written().is_some() {
            Kind::EarlyRead
        } else {
            late(before)
        };
        return Err(Contradiction::new(kind, [before, after]));
    }

    let mut events = layers.iter().flatten().copied();
    // The value's write is always there.
    let Some(write) = events.next() else {
        return Err(Contradiction::new(Kind::NoOrder, []));
    };
    let mut block = Block {
        first: write,
        last: write,
    };
    for event in events {
        if event.end < block.first.end {
            block.first = event;
        }
        if event.start > block.last.start {
            block.last = event;
        }
    }
    Ok(block)
}

fn compare(blocks: Vec<Block<'_, '_>>) -> Result<(), Contradiction> {
    // The value of one of these was there for all of the time between.
    let (mut fixed, loose): (Vec<_>, Vec<_>) = blocks
        .into_iter()
        .partition(|block| block.first.end < block.last.start);
    fixed.sort_by_key(|block| block.first.end);
    for pair in fixed.windows(2) {
        if let [earlier, later] = pair
            && later.first.end < earlier.last.start
        {
            return Err(between(earlier, later));
        }
    }

    for block in loose {
        let before = fixed.partition_point(|other| other.first.end < block.last.start);
        if let Some(other) = before.checked_sub(1).and_then(|index| fixed.get(index))
            && block.first.end < other.last.start
        {
            return Err(between(other, &block));
        }
    }
    Ok(())
}

fn between(one: &Block<'_, '_>, other: &Block<'_, '_>) -> Contradiction {
    let events = [one.first, one.last, other.first, other.last];
    let latest = if one.last.start > other.last.start {
        one.last
    } else {
        other.last
    };
    Contradiction::new(late(latest), events)
}

// What is wrong when `event` comes too late in the clock's order.
fn late(event: &Event<'_>) -> Kind {
    match event.action {
        Action::Read(None) => Kind::LostWrite,
        Action::Swap { .. } => Kind::StaleSwap,
        _ => Kind::StaleRead,
    }
}
