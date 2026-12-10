use std::{
    collections::BTreeMap,
    fmt::{Arguments, Display},
    sync::Mutex,
};

use axum::{
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};
use capsid_core::sync;
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    gpu::State,
    metrics::{BOUNDS_MS, Times},
    time::UnixMillis,
    usage::MILLI,
};
use capsid_store::{FunctionMeasures, Measures, ProjectMeasures, RouteMeasures};

use crate::{
    ApiState,
    access::{Routes, collection, on_cluster},
    control::metrics::{Gauges, Measure, MeasureCluster},
};

// API requests this daemon answered, by route pattern and status.
#[derive(Default)]
pub(crate) struct Requests(Mutex<BTreeMap<(String, u16), u64>>);

impl Requests {
    pub(crate) fn count(&self, route: &str, status: u16) {
        let mut counts = sync::lock(&self.0);
        *counts.entry((route.to_owned(), status)).or_default() += 1;
    }

    fn snapshot(&self) -> BTreeMap<(String, u16), u64> {
        sync::lock(&self.0).clone()
    }
}

type Labels<'a> = Vec<(&'a str, String)>;

// The Prometheus text format, version 0.0.4.
#[derive(Default)]
struct Text(String);

impl Text {
    fn family(&mut self, name: &str, kind: &str, help: &str) {
        self.line(format_args!("# HELP {name} {help}\n# TYPE {name} {kind}"));
    }

    fn sample(&mut self, name: &str, labels: &Labels<'_>, value: impl Display) {
        let labels: Vec<String> = labels
            .iter()
            .map(|(name, value)| {
                let value = value
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace('\n', "\\n");
                format!("{name}=\"{value}\"")
            })
            .collect();
        let labels = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{}}}", labels.join(","))
        };
        self.line(format_args!("{name}{labels} {value}"));
    }

    fn line(&mut self, line: Arguments<'_>) {
        self.0.push_str(&line.to_string());
        self.0.push('\n');
    }

    fn gauges<T>(
        &mut self,
        name: &str,
        help: &str,
        items: &[T],
        samples: impl Fn(&T) -> Vec<(Labels<'_>, String)>,
    ) {
        self.families(name, "gauge", help, items, samples);
    }

    fn counters<T>(
        &mut self,
        name: &str,
        help: &str,
        items: &[T],
        samples: impl Fn(&T) -> Vec<(Labels<'_>, String)>,
    ) {
        self.families(name, "counter", help, items, samples);
    }

    fn families<T>(
        &mut self,
        name: &str,
        kind: &str,
        help: &str,
        items: &[T],
        samples: impl Fn(&T) -> Vec<(Labels<'_>, String)>,
    ) {
        self.family(name, kind, help);
        for (labels, value) in items.iter().flat_map(samples) {
            self.sample(name, &labels, value);
        }
    }

    fn histograms<T>(
        &mut self,
        name: &str,
        help: &str,
        items: &[T],
        of: impl Fn(&T) -> (Labels<'_>, Times),
    ) {
        self.family(name, "histogram", help);
        for item in items {
            let (labels, times) = of(item);
            let mut count = 0;
            let ends = BOUNDS_MS
                .map(seconds)
                .into_iter()
                .chain(["+Inf".to_owned()]);
            for (end, more) in ends.zip(times.counts) {
                count += more;
                let mut labels = labels.clone();
                labels.push(("le", end));
                self.sample(&format!("{name}_bucket"), &labels, count);
            }

            self.sample(&format!("{name}_sum"), &labels, seconds(times.sum_ms));
            self.sample(&format!("{name}_count"), &labels, count);
        }
    }
}

// Whole units and thousandths, without the zeros at the end.
fn decimal(thousandths: u64) -> String {
    let (whole, rest) = (thousandths / MILLI, thousandths % MILLI);
    if rest == 0 {
        return whole.to_string();
    }
    format!("{whole}.{rest:03}")
        .trim_end_matches('0')
        .to_owned()
}

fn seconds(ms: u64) -> String {
    decimal(ms)
}

fn each<'a, K: ToString + 'a>(
    labels: &Labels<'a>,
    name: &'a str,
    counts: impl IntoIterator<Item = (&'a K, &'a u64)>,
) -> Vec<(Labels<'a>, String)> {
    counts
        .into_iter()
        .map(|(value, count)| {
            let mut labels = labels.clone();
            labels.push((name, value.to_string()));
            (labels, count.to_string())
        })
        .collect()
}

fn project_families(text: &mut Text, projects: &[ProjectMeasures]) {
    let of = |project: &ProjectMeasures| vec![("project", project.project.clone())];
    text.gauges(
        "capsid_instances",
        "Instances by state.",
        projects,
        |project| each(&of(project), "state", &project.instances),
    );
    text.gauges(
        "capsid_gpus_held",
        "GPUs that the instances of a project have.",
        projects,
        |project| each(&of(project), "kind", &project.gpus),
    );
    text.gauges(
        "capsid_project_suspended",
        "Whether a project is suspended.",
        projects,
        |project| vec![(of(project), u8::from(project.suspended).to_string())],
    );
    text.counters(
        "capsid_usage_total",
        "What a project used since it began, in the units of the meter.",
        projects,
        |project| {
            let usage = project.usage.iter().map(|(meter, gpu, milli)| {
                let mut labels = of(project);
                labels.push(("meter", meter.to_string()));
                labels.extend(gpu.clone().map(|kind| ("gpu", kind)));
                (labels, decimal(*milli))
            });
            usage.collect()
        },
    );
}

fn function_families(text: &mut Text, functions: &[FunctionMeasures], now: UnixMillis) {
    let of = |function: &FunctionMeasures| {
        vec![
            ("project", function.project.clone()),
            ("function", function.name.clone()),
        ]
    };
    text.gauges(
        "capsid_function_calls",
        "Calls that wait or run.",
        functions,
        |function| {
            let states = [("queued", function.queued), ("running", function.running)];
            let sample = |(state, count): (&str, u64)| {
                let mut labels = of(function);
                labels.push(("state", state.to_owned()));
                (labels, count.to_string())
            };
            states.into_iter().map(sample).collect()
        },
    );
    text.gauges(
        "capsid_function_oldest_call_seconds",
        "How long the first call in the queue has waited.",
        functions,
        |function| {
            let waited = function
                .oldest_queued
                .map_or(0, |since| now.duration_since(since).as_secs());
            vec![(of(function), waited.to_string())]
        },
    );
    text.gauges(
        "capsid_function_sandboxes",
        "Sandboxes of a function by state.",
        functions,
        |function| each(&of(function), "state", &function.sandboxes),
    );
    text.counters(
        "capsid_function_calls_ended_total",
        "Calls by how they ended.",
        functions,
        |function| each(&of(function), "result", &function.calls),
    );
    text.histograms(
        "capsid_function_call_seconds",
        "How long calls ran, without the time in the queue.",
        functions,
        |function| (of(function), function.call_times),
    );
    text.histograms(
        "capsid_function_setup_seconds",
        "How long sandboxes took from their worker to their first call.",
        functions,
        |function| (of(function), function.setup_times),
    );
}

fn route_families(text: &mut Text, routes: &[RouteMeasures]) {
    let of = |route: &RouteMeasures| {
        vec![
            ("project", route.project.clone()),
            ("route", route.name.clone()),
        ]
    };
    text.counters(
        "capsid_route_requests_total",
        "Requests by the status of the answer, also those that the edge refused.",
        routes,
        |route| each(&of(route), "status", &route.answers),
    );
    text.histograms(
        "capsid_route_request_seconds",
        "How long requests took until the whole answer was sent.",
        routes,
        |route| (of(route), route.times),
    );
}

fn render(text: &mut Text, measures: &Measures, now: UnixMillis) {
    project_families(text, &measures.projects);
    function_families(text, &measures.functions, now);
    route_families(text, &measures.routes);
}

fn render_cluster(
    text: &mut Text,
    gauges: &Gauges,
    requests: &BTreeMap<(String, u16), u64>,
    now: UnixMillis,
) {
    text.family(
        "capsid_worker_online",
        "gauge",
        "Whether a controller hears from a worker.",
    );
    for (node, online) in &gauges.workers {
        let labels = vec![("node", node.to_string())];
        text.sample("capsid_worker_online", &labels, u8::from(*online));
    }

    let mut counts: BTreeMap<(String, String, &str), u64> = BTreeMap::new();
    for (node, gpu) in &gauges.gpus {
        let state = match gpu.state {
            State::Ready if gpu.holder.is_some() => "held",
            State::Ready => "free",
            _ => gpu.state.name(),
        };
        *counts
            .entry((node.to_string(), gpu.kind.to_string(), state))
            .or_default() += 1;
    }

    text.family("capsid_gpus", "gauge", "GPUs by worker, kind, and state.");
    for ((node, kind, state), count) in counts {
        let labels = vec![("node", node), ("kind", kind), ("state", state.to_owned())];
        text.sample("capsid_gpus", &labels, count);
    }

    let measured: Vec<_> = gauges
        .gpus
        .iter()
        .filter_map(|(node, gpu)| Some((node, gpu, gpu.used?)))
        .collect();
    let gauge = |text: &mut Text, name: &str, help: &str, value: &dyn Fn(usize) -> Option<u64>| {
        text.family(name, "gauge", help);
        for (index, (node, gpu, _)) in measured.iter().enumerate() {
            if let Some(value) = value(index) {
                let labels = vec![
                    ("node", node.to_string()),
                    ("gpu", gpu.uuid.clone()),
                    ("kind", gpu.kind.to_string()),
                ];
                text.sample(name, &labels, value);
            }
        }
    };
    let used = |index: usize| measured.get(index).map(|(_, _, used)| *used);
    gauge(
        text,
        "capsid_gpu_busy_percent",
        "How much of the time a GPU ran something.",
        &|index| used(index).map(|used| used.busy_percent.into()),
    );
    gauge(
        text,
        "capsid_gpu_memory_used_mib",
        "Memory in use on a GPU.",
        &|index| used(index).map(|used| used.memory_mib),
    );
    gauge(
        text,
        "capsid_gpu_power_watts",
        "What a GPU draws.",
        &|index| used(index)?.watts.map(u64::from),
    );
    gauge(
        text,
        "capsid_gpu_temperature_celsius",
        "How hot a GPU is.",
        &|index| used(index)?.celsius.map(u64::from),
    );

    text.family(
        "capsid_gpu_waiting",
        "gauge",
        "Instances that wait for a worker, by the kinds of GPU they ask for.",
    );
    for (kinds, (count, _)) in &gauges.gpu_waits {
        text.sample("capsid_gpu_waiting", &vec![("kinds", kinds.clone())], count);
    }

    text.family(
        "capsid_gpu_oldest_wait_seconds",
        "gauge",
        "How long the first of them has waited.",
    );
    for (kinds, (_, since)) in &gauges.gpu_waits {
        text.sample(
            "capsid_gpu_oldest_wait_seconds",
            &vec![("kinds", kinds.clone())],
            now.duration_since(*since).as_secs(),
        );
    }

    text.family(
        "capsid_api_requests_total",
        "counter",
        "API requests that this daemon answered.",
    );
    for ((route, status), count) in requests {
        let labels = vec![("route", route.clone()), ("status", status.to_string())];
        text.sample("capsid_api_requests_total", &labels, count);
    }
}

fn answer(text: Text) -> Response {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        text.0,
    )
        .into_response()
}

async fn metrics(state: ApiState) -> Result<Response> {
    let gauges = state.call(MeasureCluster).await?;
    let (mut text, now) = (Text::default(), UnixMillis::now());
    render(&mut text, &gauges.measures, now);
    render_cluster(&mut text, &gauges, &state.requests.snapshot(), now);
    Ok(answer(text))
}

async fn project_metrics(state: ApiState) -> Result<Response> {
    let measures = state.call(Measure).await?;
    let mut text = Text::default();
    render(&mut text, &measures, UnixMillis::now());
    Ok(answer(text))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::METRICS,
            on_cluster(ObjectKind::Metrics),
            get(metrics),
        )
        .route(
            route::PROJECT_METRICS,
            collection(ObjectKind::Usage),
            get(project_metrics),
        )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use capsid_model::{NodeId, gpu::Use, testing, usage::Meter};

    use super::*;

    #[test]
    fn test_metrics_have_escaped_labels_and_counts_that_add_up() {
        let mut times = Times::of(Duration::from_millis(70));
        times.observe(Duration::from_secs(2));
        let measures = Measures {
            projects: vec![ProjectMeasures {
                project: "team \"a\"".into(),
                instances: [("running", 2)].into(),
                usage: vec![
                    (Meter::VcpuSeconds, None, 1500),
                    (Meter::GpuSeconds, Some("l4-24gb".into()), 2000),
                ],
                ..ProjectMeasures::default()
            }],
            functions: vec![FunctionMeasures {
                project: "acme".into(),
                name: "embed".into(),
                queued: 3,
                oldest_queued: Some(UnixMillis::from_secs(10)),
                calls: [("returned".to_owned(), 2)].into(),
                call_times: times,
                ..FunctionMeasures::default()
            }],
            routes: Vec::new(),
        };
        let mut gpu = testing::gpu("one", "l4-24gb");
        gpu.used = Some(Use {
            busy_percent: 40,
            ..Use::default()
        });
        let gauges = Gauges {
            measures,
            workers: [(NodeId::new(), true)].into(),
            gpus: vec![(NodeId::new(), gpu)],
            gpu_waits: [("any".to_owned(), (4, UnixMillis::from_secs(5)))].into(),
        };
        let requests = BTreeMap::from([((route::INSTANCES.to_owned(), 200), 3)]);
        let (mut text, now) = (Text::default(), UnixMillis::from_secs(25));
        render(&mut text, &gauges.measures, now);
        render_cluster(&mut text, &gauges, &requests, now);
        for line in [
            r#"capsid_instances{project="team \"a\"",state="running"} 2"#,
            r#"capsid_usage_total{project="team \"a\"",meter="vcpu_seconds"} 1.5"#,
            r#"capsid_usage_total{project="team \"a\"",meter="gpu_seconds",gpu="l4-24gb"} 2"#,
            r#"capsid_function_calls{project="acme",function="embed",state="queued"} 3"#,
            r#"capsid_function_oldest_call_seconds{project="acme",function="embed"} 15"#,
            r#"capsid_function_calls_ended_total{project="acme",function="embed",result="returned"} 2"#,
            r#"capsid_function_call_seconds_bucket{project="acme",function="embed",le="0.05"} 0"#,
            r#"capsid_function_call_seconds_bucket{project="acme",function="embed",le="0.1"} 1"#,
            r#"capsid_function_call_seconds_bucket{project="acme",function="embed",le="+Inf"} 2"#,
            r#"capsid_function_call_seconds_sum{project="acme",function="embed"} 2.07"#,
            r#"capsid_gpu_waiting{kinds="any"} 4"#,
            r#"capsid_gpu_oldest_wait_seconds{kinds="any"} 20"#,
            r#"capsid_api_requests_total{route="/v1/instances",status="200"} 3"#,
        ] {
            assert!(
                text.0.lines().any(|found| found == line),
                "{line}\n{}",
                text.0
            );
        }
        assert!(text.0.contains(r#"kind="l4-24gb",state="free"} 1"#));
        assert!(text.0.contains(r#"kind="l4-24gb"} 40"#));
        assert!(text.0.ends_with('\n'));
    }
}
