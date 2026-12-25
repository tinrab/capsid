use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    access::{Action, ObjectKind, Verb},
    activity::{DEFAULT_LIMIT, Entry, MAX_LIMIT, Query},
};
use capsid_store::Filter;

use crate::tokens::Caller;

pub(crate) struct Record {
    pub entry: Entry,
}

impl Request for Record {
    type Reply = ();

    // A follower refuses the mutation itself, so only the leader has
    // something to record.
    fn run(self, context: Context<'_>) -> Result<()> {
        if context.store.is_leader() {
            context.store.record_activity(&self.entry)?;
        }
        Ok(())
    }
}

pub(crate) struct List {
    pub caller: Caller,

    pub query: Query,
}

impl Request for List {
    type Reply = Vec<Entry>;

    // The caller's project, or every project for a caller who selects all of
    // them. Without `activity.read` there, only the caller's own requests.
    fn run(self, context: Context<'_>) -> Result<Vec<Entry>> {
        let read = Action::new(ObjectKind::Activity, Verb::Read);
        let own = !self.caller.holds_here(context.store, read, context.wall)?;
        let filter = Filter {
            scope: self.caller.scope,
            token: self.query.token,
            principal: own.then(|| self.caller.principal.clone()),
            since: self.query.since,
            limit: self.query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
        };
        Ok(context.store.list_activity(&filter)?)
    }
}
