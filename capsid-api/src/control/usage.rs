use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    access::{Action, Object, ObjectKind, Verb},
    price::{Level, SetRequest},
    time::UnixMillis,
    usage::{Export, Query, Total},
};
use capsid_store::Scope;

use crate::{
    control::projects::{changed, hidden, owner, require_parent},
    tokens::Caller,
};

const READ: Action = Action::new(ObjectKind::Usage, Verb::Read);

// The selected project and everything below it, or every project.
fn selected(context: &Context<'_>) -> Scope {
    context
        .store
        .scope()
        .project()
        .map_or(Scope::All, Scope::Subtree)
}

pub(crate) struct Totals {
    pub query: Query,
}

impl Request for Totals {
    type Reply = Vec<Total>;

    fn run(self, context: Context<'_>) -> Result<Vec<Total>> {
        let scope = selected(&context);
        Ok(context.store.usage_totals(scope, &self.query)?)
    }
}

pub(crate) struct Exported {
    pub after: Option<UnixMillis>,
}

impl Request for Exported {
    type Reply = Export;

    fn run(self, context: Context<'_>) -> Result<Export> {
        let scope = selected(&context);
        Ok(context.store.export_usage(scope, self.after)?)
    }
}

// What a project pays: the prices of a named project, else of the caller's own,
// else of the cluster.
pub(crate) struct Prices {
    pub caller: Caller,

    pub project: Option<String>,
}

impl Request for Prices {
    type Reply = Vec<Level>;

    fn run(self, context: Context<'_>) -> Result<Vec<Level>> {
        let project = owner(&context, &self.caller, self.project.as_deref())?;
        let object = Object::scope(project);
        if !self
            .caller
            .holds(context.store, READ, &object, project, context.wall)?
        {
            return Err(hidden(self.project.as_deref().unwrap_or("the cluster")));
        }
        Ok(context.store.list_prices(project)?)
    }
}

// Whoever may change a project sets what it pays, so a project cannot lower its
// own prices.
pub(crate) struct SetPrices {
    pub caller: Caller,

    pub request: SetRequest,
}

impl Request for SetPrices {
    type Reply = Level;

    fn run(self, context: Context<'_>) -> Result<Level> {
        let project = match &self.request.project {
            Some(target) => Some(changed(&context, &self.caller, target)?.id),
            None => {
                require_parent(&context, &self.caller, None)?;
                None
            }
        };
        Ok(context
            .store
            .set_prices(project, &self.request, context.wall)?)
    }
}
