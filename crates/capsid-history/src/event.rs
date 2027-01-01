use std::collections::HashMap;

use crate::report::Kind;

// What one operation did to one key, or saw of it.
pub(crate) struct Event<'h> {
    // Its index in the history; the key's absence at the start has none.
    pub(crate) operation: Option<usize>,

    pub(crate) action: Action<'h>,

    pub(crate) start: u64,

    pub(crate) end: u64,
}

#[derive(Clone, Copy)]
pub(crate) enum Action<'h> {
    Write(&'h str),
    Swap {
        from: Option<&'h str>,
        to: Option<&'h str>,
    },
    Delete,
    Read(Option<&'h str>),
    Add(&'h str),
    ReadAll(&'h [String]),
}

pub(crate) struct Contradiction {
    pub(crate) kind: Kind,

    pub(crate) operations: Vec<usize>,
}

impl<'h> Event<'h> {
    pub(crate) const UNKNOWN: u64 = u64::MAX;

    pub(crate) fn new(operation: usize, action: Action<'h>, start: u64, end: Option<u64>) -> Self {
        // Zero is before every operation.
        Self {
            operation: Some(operation),
            action,
            start: start.saturating_add(1),
            end: end.map_or(Self::UNKNOWN, |end| end.saturating_add(1)),
        }
    }

    // A key is absent before the first operation.
    pub(crate) fn absence() -> Self {
        Self {
            operation: None,
            action: Action::Delete,
            start: 0,
            end: 0,
        }
    }

    pub(crate) fn written(&self) -> Option<&'h str> {
        match self.action {
            Action::Write(value) | Action::Add(value) => Some(value),
            Action::Swap { to, .. } => to,
            Action::Delete | Action::Read(_) | Action::ReadAll(_) => None,
        }
    }

    // Whether it leaves the key absent.
    pub(crate) fn deletes(&self) -> bool {
        matches!(self.action, Action::Delete | Action::Swap { to: None, .. })
    }

    // Whether it took effect, by its own answer.
    pub(crate) fn known(&self) -> bool {
        self.end != Self::UNKNOWN
    }
}

impl Contradiction {
    pub(crate) fn new<'e, 'h: 'e>(
        kind: Kind,
        events: impl IntoIterator<Item = &'e Event<'h>>,
    ) -> Self {
        Self {
            kind,
            operations: events
                .into_iter()
                .filter_map(|event| event.operation)
                .collect(),
        }
    }

    // An event that saw a value which no write put there.
    pub(crate) fn unexplained(
        event: &Event<'_>,
        value: &str,
        refused: &HashMap<&str, usize>,
    ) -> Self {
        match refused.get(value) {
            Some(write) => Self {
                kind: Kind::RefusedWrite,
                operations: event.operation.into_iter().chain([*write]).collect(),
            },
            None => Self::new(Kind::UnwrittenValue, [event]),
        }
    }
}
