use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    access::{Action, ObjectKind, Verb},
    event::{DEFAULT_LIMIT, Kind, MAX_LIMIT, Page, Query},
};
use capsid_store::EventFilter;

use crate::tokens::Caller;

pub(crate) struct List {
    pub caller: Caller,

    pub query: Query,
}

impl Request for List {
    type Reply = Page;

    // The caller's scope, narrowed to the kinds the caller may read there;
    // a caller who may read none of them gets an empty page.
    fn run(self, context: Context<'_>) -> Result<Page> {
        let mut kinds = Vec::new();
        for kind in self.query.kinds()? {
            let read = Action::new(object_kind(kind), Verb::Read);
            if self.caller.holds_here(context.store, read, context.wall)? {
                kinds.push(kind);
            }
        }

        let filter = EventFilter {
            scope: self.caller.scope,
            after: self.query.after,
            kinds,
            name: self.query.name,
            limit: self.query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
        };
        Ok(context.store.list_events(&filter)?)
    }
}

fn object_kind(kind: Kind) -> ObjectKind {
    match kind {
        Kind::Instance | Kind::Run => ObjectKind::Instance,
        Kind::Workload | Kind::JobRun => ObjectKind::Workload,
        Kind::Volume => ObjectKind::Volume,
        Kind::Durable => ObjectKind::Durable,
        Kind::JobGroup => ObjectKind::JobGroup,
    }
}
