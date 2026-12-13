// Weakened rules the simulation must catch, each switched on for one test
// thread.

use std::cell::Cell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mutation {
    None,

    // An append is acknowledged once one replica holds it.
    AckOne,

    // A claim reaches the replicas alone, not those before the change.
    SkipPrevious,

    // A claim adopts the log with the highest last index.
    HighestIndex,

    // A claim adopts by the generation of the last entry, then its index.
    LastEntry,

    // A trim goes past the snapshot.
    TrimPastSnapshot,
}

thread_local! {
    static ACTIVE: Cell<Mutation> = const { Cell::new(Mutation::None) };
}

pub(crate) fn mutated(mutation: Mutation) -> bool {
    ACTIVE.with(|active| active.get() == mutation)
}

pub(crate) fn set(mutation: Mutation) {
    ACTIVE.with(|active| active.set(mutation));
}
