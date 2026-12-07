use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    time::UnixMillis,
    usage::{Export, Query, Total},
};
use capsid_store::Scope;

// Usage of the selected project and everything below it, or of every project.
pub(crate) struct Totals {
    pub query: Query,
}

impl Request for Totals {
    type Reply = Vec<Total>;

    fn run(self, context: Context<'_>) -> Result<Vec<Total>> {
        let scope = match context.store.scope().project() {
            Some(project) => Scope::Subtree(project),
            None => Scope::All,
        };
        Ok(context.store.usage_totals(scope, &self.query)?)
    }
}

pub(crate) struct Exported {
    pub after: Option<UnixMillis>,
}

impl Request for Exported {
    type Reply = Export;

    fn run(self, context: Context<'_>) -> Result<Export> {
        Ok(context.store.export_usage(self.after)?)
    }
}
