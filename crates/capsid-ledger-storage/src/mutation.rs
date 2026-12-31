// Weakened rules the simulation must catch, each switched on for one test
// thread.

use std::cell::Cell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mutation {
    None,

    // A retry isn't recognized in the window of recent writes.
    SkipWindow,

    // A retry isn't recognized by the index that it expects.
    SkipPlace,

    // A write goes in whoever holds the claim.
    SkipClaim,

    // A write whose majority didn't answer is said not to be there.
    FailAsNotDone,

    // A trim drops entries that a retry may still ask for.
    TrimWindow,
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
