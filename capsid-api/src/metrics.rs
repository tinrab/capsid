use std::{collections::BTreeMap, sync::Mutex};

use axum::{
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};
use capsid_error::Result;
use capsid_model::{access::ObjectKind, api::route};

use crate::{
    ApiState,
    access::{Routes, on_cluster},
    control::metrics::{Gauges, Measure},
};

// API requests this daemon answered, by route pattern and status.
#[derive(Default)]
pub(crate) struct Requests(Mutex<BTreeMap<(String, u16), u64>>);

impl Requests {
    pub(crate) fn count(&self, route: &str, status: u16) {
        let mut counts = capsid_core::sync::lock(&self.0);
        *counts.entry((route.to_owned(), status)).or_default() += 1;
    }

    fn snapshot(&self) -> BTreeMap<(String, u16), u64> {
        capsid_core::sync::lock(&self.0).clone()
    }
}

// Escapes a label value for the Prometheus text format.
fn label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

// The Prometheus text format, version 0.0.4.
fn render(gauges: &Gauges, requests: &BTreeMap<(String, u16), u64>) -> String {
    let mut lines = vec!["# TYPE capsid_instances gauge".to_owned()];
    lines.extend(gauges.instances.iter().map(|instances| {
        format!(
            "capsid_instances{{project=\"{}\",state=\"{}\"}} {}",
            label(&instances.project),
            instances.state,
            instances.count
        )
    }));
    lines.push("# TYPE capsid_project_suspended gauge".to_owned());
    lines.extend(gauges.suspended.iter().map(|project| {
        format!(
            "capsid_project_suspended{{project=\"{}\"}} 1",
            label(project)
        )
    }));
    lines.push("# TYPE capsid_usage_milli gauge".to_owned());
    lines.extend(gauges.usage.iter().map(|usage| {
        format!(
            "capsid_usage_milli{{project=\"{}\",meter=\"{}\"}} {}",
            label(&usage.project),
            usage.meter,
            usage.milli
        )
    }));
    lines.push("# TYPE capsid_api_requests_total counter".to_owned());
    lines.extend(requests.iter().map(|((route, status), count)| {
        format!(
            "capsid_api_requests_total{{route=\"{}\",status=\"{status}\"}} {count}",
            label(route)
        )
    }));
    lines.push(String::new());
    lines.join("\n")
}

async fn metrics(state: ApiState) -> Result<Response> {
    let gauges = state.call(Measure).await?;
    let text = render(&gauges, &state.requests.snapshot());
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response())
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::METRICS,
        on_cluster(ObjectKind::Metrics),
        get(metrics),
    )
}

#[cfg(test)]
mod tests {
    use capsid_model::usage::Meter;

    use super::*;
    use crate::control::metrics::{InstanceCount, UsageTotal};

    #[test]
    fn test_metrics_render_labels_escaped_and_counters_by_route() {
        let gauges = Gauges {
            instances: vec![InstanceCount {
                project: "team \"a\"".into(),
                state: "running",
                count: 2,
            }],
            suspended: vec!["team-b".into()],
            usage: vec![UsageTotal {
                project: "team-b".into(),
                meter: Meter::VcpuSeconds,
                milli: 1500,
            }],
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
        assert!(text.ends_with('\n'));
    }
}
