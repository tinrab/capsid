// The check of a key that only grows: a list, in which the order of the
// elements is that of the adds, or a set. The reads by their size and the adds
// between them are in a known order, so nothing has to be searched.

use std::{
    collections::{HashMap, HashSet},
    mem,
};

use crate::{
    chain,
    event::{Action, Contradiction, Event},
    report::Kind,
};

pub(crate) fn check<'h>(
    events: &[Event<'h>],
    refused: &HashMap<&'h str, usize>,
    ordered: bool,
) -> Result<(), Contradiction> {
    let mut adds = HashMap::new();
    let mut reads: Vec<(&Event<'h>, &'h [String])> = Vec::new();
    for event in events {
        match event.action {
            Action::Add(element) => {
                adds.insert(element, event);
            }
            Action::ReadAll(elements) => reads.push((event, elements)),
            // A key that is absent has no elements.
            Action::Read(None) => reads.push((event, &[])),
            _ => {}
        }
    }

    reads.sort_by_key(|(_, elements)| elements.len());
    let mut layers = Vec::new();
    let mut same = Vec::new();
    let mut held: HashSet<&str> = HashSet::new();
    let mut last: Option<(&Event<'h>, &'h [String])> = None;
    for (read, elements) in reads {
        let mut distinct = HashSet::new();
        let mut new = Vec::new();
        for element in elements {
            let Some(add) = adds.get(element.as_str()) else {
                return Err(Contradiction::unexplained(read, element, refused));
            };
            if !distinct.insert(element.as_str()) {
                return Err(Contradiction::new(Kind::RepeatedElement, [*add, read]));
            }

            if !held.contains(element.as_str()) {
                new.push(*add);
            }
        }

        if let Some((other, before)) = last {
            let agrees = if ordered {
                elements.starts_with(before)
            } else {
                held.is_subset(&distinct)
            };
            if !agrees {
                return Err(Contradiction::new(Kind::Disagreement, [other, read]));
            }
        }

        if !new.is_empty() {
            layers.push(mem::take(&mut same));
            if ordered {
                layers.extend(new.into_iter().map(|add| vec![add]));
            } else {
                layers.push(new);
            }
        }

        same.push(read);
        held = distinct;
        last = Some((read, elements));
    }

    layers.push(same);
    layers.push(
        adds.into_iter()
            .filter(|(element, add)| add.known() && !held.contains(element))
            .map(|(_, add)| add)
            .collect(),
    );
    let Some((before, after)) = chain::contradiction(&layers) else {
        return Ok(());
    };
    let kind = match (before.action, after.action) {
        (Action::ReadAll(_) | Action::Read(_), Action::Add(_)) => Kind::LostWrite,
        (Action::ReadAll(_) | Action::Read(_), _) => Kind::StaleRead,
        (_, Action::Add(_)) => Kind::Disagreement,
        _ => Kind::EarlyRead,
    };
    Err(Contradiction::new(kind, [before, after]))
}
