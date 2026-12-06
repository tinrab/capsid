use std::collections::BTreeMap;

use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ObservedState, ProjectId,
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

// What the metrics endpoint reports from the controller's records.
pub(crate) struct Gauges {
    pub instances: Vec<(String, &'static str, u64)>,

    pub suspended: Vec<String>,

    pub usage: Vec<(String, Total)>,
}

pub(crate) struct Measure;

impl Request for Measure {
    type Reply = Gauges;

    fn run(self, context: Context<'_>) -> Result<Gauges> {
        let store = context.store;
        let projects = store.list_projects()?;
        let name = |id: ProjectId| {
            projects
                .iter()
                .find(|project| project.id == id)
                .map_or_else(|| id.to_string(), |project| project.name.clone())
        };
        let mut instances = BTreeMap::<(String, &'static str), u64>::new();
        for instance in store.all_instances()? {
            if instance.observed == ObservedState::Removed {
                continue;
            }

            *instances
                .entry((name(instance.project), instance.observed.kind()))
                .or_default() += 1;
        }

        let usage = store
            .usage_totals(None, &Query::default())?
            .into_iter()
            .map(|total| (name(total.project), total))
            .collect();
        Ok(Gauges {
            instances: instances
                .into_iter()
                .map(|((project, state), count)| (project, state, count))
                .collect(),
            suspended: projects
                .iter()
                .filter(|project| project.suspension.is_some())
                .map(|project| project.name.clone())
                .collect(),
            usage,
        })
    }
}
