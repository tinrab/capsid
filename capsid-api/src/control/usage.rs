use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ProjectId,
    time::UnixMillis,
    usage::{Export, Query, Total},
};

pub(crate) struct Totals {
    // `None` for every project.
    pub project: Option<ProjectId>,

    pub query: Query,
}

impl Request for Totals {
    type Reply = Vec<Total>;

    fn run(self, context: Context<'_>) -> Result<Vec<Total>> {
        Ok(context.store.usage_totals(self.project, &self.query)?)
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
