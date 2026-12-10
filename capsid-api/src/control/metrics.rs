use std::collections::BTreeMap;

use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ObservedState, ProjectId,
    usage::{Meter, Query},
};
use capsid_store::Scope;

// Instances of one project in one observed state.
pub(crate) struct InstanceCount {
    pub project: String,

    pub state: &'static str,

    pub count: u64,
}

// One project's use of one meter over the retained hours, in thousandths.
pub(crate) struct UsageTotal {
    pub project: String,

    pub meter: Meter,

    pub milli: u64,
}

// What the metrics endpoint reports from the controller's records, with
// projects by path: two nested projects may share a name.
pub(crate) struct Gauges {
    pub instances: Vec<InstanceCount>,

    pub suspended: Vec<String>,

    pub usage: Vec<UsageTotal>,
}

pub(crate) struct Measure;

impl Request for Measure {
    type Reply = Gauges;

    fn run(self, context: Context<'_>) -> Result<Gauges> {
        let store = context.store;
        let projects = store.list_projects()?;
        let path = |id: ProjectId| {
            projects
                .iter()
                .find(|project| project.id == id)
                .map_or_else(|| id.to_string(), |project| project.path.to_string())
        };
        let mut instances = BTreeMap::<(String, &'static str), u64>::new();
        for instance in store.all_instances()? {
            if instance.observed != ObservedState::Removed {
                *instances
                    .entry((path(instance.project), instance.observed.kind().as_str()))
                    .or_default() += 1;
            }
        }

        let usage = store
            .usage_totals(Scope::All, &Query::default())?
            .into_iter()
            .map(|total| UsageTotal {
                project: path(total.project),
                meter: total.meter,
                milli: total.milli,
            })
            .collect();
        Ok(Gauges {
            instances: instances
                .into_iter()
                .map(|((project, state), count)| InstanceCount {
                    project,
                    state,
                    count,
                })
                .collect(),
            suspended: projects
                .iter()
                .filter(|project| project.suspension.is_some())
                .map(|project| project.path.to_string())
                .collect(),
            usage,
        })
    }
}
