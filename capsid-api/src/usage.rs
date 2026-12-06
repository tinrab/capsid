use std::{collections::BTreeMap, fmt::Write, sync::Mutex};

use axum::{
    Json, Router,
    extract::Query,
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    usage::{self, Export, ExportQuery, Total},
};

use crate::{
    ApiState,
    control::usage::{self as control, Gauges},
};

// API requests this daemon answered, by route pattern and status.
#[derive(Default)]
pub(crate) struct Requests(Mutex<BTreeMap<(String, u16), u64>>);

impl Requests {
    pub(crate) fn count(&self, route: &str, status: u16) {
        let mut counts = capsid_host::lock(&self.0);
        *counts.entry((route.to_owned(), status)).or_default() += 1;
    }

    fn snapshot(&self) -> BTreeMap<(String, u16), u64> {
        capsid_host::lock(&self.0).clone()
    }
}

async fn totals(state: ApiState, Query(query): Query<usage::Query>) -> Result<Json<Vec<Total>>> {
    let project = state.caller()?.scope();
    state
        .call(control::Totals { project, query })
        .await
        .map(Json)
}

async fn export(state: ApiState, Query(query): Query<ExportQuery>) -> Result<Json<Export>> {
    state
        .call(control::Exported { after: query.after })
        .await
        .map(Json)
}

// Escapes a label value for the Prometheus text format.
fn label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn render(gauges: &Gauges, requests: &BTreeMap<(String, u16), u64>) -> String {
    let mut text = String::new();
    let _ = writeln!(text, "# TYPE capsid_instances gauge");
    for (project, state, count) in &gauges.instances {
        let _ = writeln!(
            text,
            "capsid_instances{{project=\"{}\",state=\"{state}\"}} {count}",
            label(project)
        );
    }

    let _ = writeln!(text, "# TYPE capsid_project_suspended gauge");
    for project in &gauges.suspended {
        let _ = writeln!(
            text,
            "capsid_project_suspended{{project=\"{}\"}} 1",
            label(project)
        );
    }

    // Amounts over the retained hours, in thousandths of each meter's unit.
    let _ = writeln!(text, "# TYPE capsid_usage_milli gauge");
    for (project, total) in &gauges.usage {
        let _ = writeln!(
            text,
            "capsid_usage_milli{{project=\"{}\",meter=\"{}\"}} {}",
            label(project),
            total.meter,
            total.milli
        );
    }

    let _ = writeln!(text, "# TYPE capsid_api_requests_total counter");
    for ((route, status), count) in requests {
        let _ = writeln!(
            text,
            "capsid_api_requests_total{{route=\"{}\",status=\"{status}\"}} {count}",
            label(route)
        );
    }
    text
}

async fn metrics(state: ApiState) -> Result<Response> {
    let gauges = state.call(control::Measure).await?;
    let text = render(&gauges, &state.requests.snapshot());
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response())
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::USAGE, get(totals))
        .route(route::USAGE_EXPORT, get(export))
        .route(route::METRICS, get(metrics))
}

#[cfg(test)]
mod tests {
    use capsid_model::{ProjectId, usage::Meter};

    use super::*;

    #[test]
    fn test_metrics_render_labels_escaped_and_counters_by_route() {
        let gauges = Gauges {
            instances: vec![("team \"a\"".into(), "running", 2)],
            suspended: vec!["team-b".into()],
            usage: vec![(
                "team-b".into(),
                Total {
                    project: ProjectId::new(),
                    meter: Meter::VcpuSeconds,
                    name: None,
                    hour: None,
                    milli: 1500,
                },
            )],
        };
        let requests = BTreeMap::from([((route::INSTANCES.to_owned(), 200), 3)]);
        let text = render(&gauges, &requests);
        assert!(text.contains("capsid_instances{project=\"team \\\"a\\\"\",state=\"running\"} 2"));
        assert!(text.contains("capsid_project_suspended{project=\"team-b\"} 1"));
        assert!(
            text.contains("capsid_usage_milli{project=\"team-b\",meter=\"vcpu_seconds\"} 1500")
        );
        assert!(
            text.contains("capsid_api_requests_total{route=\"/v1/instances\",status=\"200\"} 3")
        );
    }
}
