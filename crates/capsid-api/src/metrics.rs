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
use capsid_core::{sync, units::mib};
use capsid_error::Result;
use capsid_model::{
    NodeId,
    access::ObjectKind,
    api::route,
    edge::addresses::{AddressInspection, AddressState},
    gpu::{Gpu, State, Use},
    metrics::{BOUNDS_MS, Times},
    time::UnixMillis,
    usage::MILLI,
};
use capsid_placement::node::Capacity;
use capsid_store::{
    DurableMeasures, FunctionMeasures, LedgerMeasures, Measures, OffsiteStatus, ProjectMeasures,
    RouteMeasures, ShardMeasures, VolumeMeasures,
};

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
                .map(decimal)
                .into_iter()
                .chain(["+Inf".to_owned()]);
            for (end, more) in ends.zip(times.counts) {
                count += more;
                let mut labels = labels.clone();
                labels.push(("le", end));
                self.sample(&format!("{name}_bucket"), &labels, count);
            }

            self.sample(&format!("{name}_sum"), &labels, decimal(times.sum_ms));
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
        "capsid_unreadable_objects",
        "Objects of a project's buckets whose bytes no online worker has.",
        projects,
        |project| vec![(of(project), project.unreadable_objects.to_string())],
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

fn durable_families(text: &mut Text, classes: &[DurableMeasures]) {
    let shards = |class: &DurableMeasures, value: fn(&ShardMeasures) -> u64| {
        class
            .shards
            .iter()
            .map(|shard| {
                let labels = vec![
                    ("project", class.project.clone()),
                    ("class", class.name.clone()),
                    ("shard", shard.index.to_string()),
                ];
                (labels, value(shard).to_string())
            })
            .collect()
    };
    text.counters(
        "capsid_durable_requests_total",
        "Requests, alarm runs, and socket messages that reached the shard's durables.",
        classes,
        |class| shards(class, |shard| shard.requests),
    );
    text.counters(
        "capsid_durable_commits_total",
        "Commits that a majority of the shard's replicas acknowledged.",
        classes,
        |class| shards(class, |shard| shard.commits),
    );
    text.counters(
        "capsid_durable_resets_total",
        "Objects of the shard that were reset.",
        classes,
        |class| shards(class, |shard| shard.resets),
    );
    text.counters(
        "capsid_durable_alarms_total",
        "Alarm runs on the shard's objects, also those that failed.",
        classes,
        |class| shards(class, |shard| shard.alarms),
    );
    text.counters(
        "capsid_durable_failed_alarms_total",
        "Alarm runs on the shard's objects that failed.",
        classes,
        |class| shards(class, |shard| shard.failed_alarms),
    );
    text.gauges(
        "capsid_durable_stored_bytes",
        "What the shard's durables store, as the worker that keeps it reported.",
        classes,
        |class| shards(class, |shard| shard.stored_bytes),
    );
    text.gauges(
        "capsid_durable_sockets",
        "WebSockets open to the shard's objects.",
        classes,
        |class| shards(class, |shard| shard.sockets),
    );
    text.gauges(
        "capsid_durable_shard_generation",
        "The shard's generation, which rises with each new owner or set of replicas.",
        classes,
        |class| shards(class, |shard| shard.generation),
    );
    text.histograms(
        "capsid_durable_commit_seconds",
        "How long commits of the class took to become durable.",
        classes,
        |class| {
            let labels = vec![
                ("project", class.project.clone()),
                ("class", class.name.clone()),
            ];
            (labels, class.commit_times)
        },
    );
}

fn ledger_families(text: &mut Text, ledgers: &[LedgerMeasures]) {
    let of = |ledger: &LedgerMeasures, value: u64| {
        vec![(
            vec![
                ("project", ledger.project.clone()),
                ("ledger", ledger.name.clone()),
            ],
            value.to_string(),
        )]
    };
    text.counters(
        "capsid_ledger_appends_total",
        "Appends that a majority of the ledger's replicas acknowledged.",
        ledgers,
        |ledger| of(ledger, ledger.appends),
    );
    text.counters(
        "capsid_ledger_append_bytes_total",
        "The bytes of the entries appended to the ledger.",
        ledgers,
        |ledger| of(ledger, ledger.append_bytes),
    );
    text.gauges(
        "capsid_ledger_stored_bytes",
        "What the ledger stores, snapshots included, as its sequencer last reported.",
        ledgers,
        |ledger| of(ledger, ledger.stored_bytes),
    );
    text.gauges(
        "capsid_ledger_generation",
        "The ledger's generation, which rises each time its sequencer or replicas change.",
        ledgers,
        |ledger| of(ledger, ledger.generation),
    );
}

fn volume_families(text: &mut Text, volumes: &[VolumeMeasures]) {
    let of = |volume: &VolumeMeasures, value: Option<u64>| {
        value
            .map(|value| {
                let labels = vec![
                    ("project", volume.project.clone()),
                    ("volume", volume.name.clone()),
                ];
                (labels, value.to_string())
            })
            .into_iter()
            .collect()
    };
    text.gauges(
        "capsid_volume_size_bytes",
        "The size of the volume.",
        volumes,
        |volume| of(volume, Some(mib(volume.size_mib))),
    );
    text.gauges(
        "capsid_volume_used_bytes",
        "What the volume's filesystem holds, as a sandbox that mounts it last said.",
        volumes,
        |volume| {
            of(
                volume,
                volume.usage.map(|usage| usage.filesystem.used_bytes),
            )
        },
    );
    text.gauges(
        "capsid_volume_available_bytes",
        "What can still be written to the volume, as a sandbox that mounts it last said.",
        volumes,
        |volume| {
            of(
                volume,
                volume.usage.map(|usage| usage.filesystem.available_bytes),
            )
        },
    );
    text.gauges(
        "capsid_volume_inodes",
        "How many files and directories the volume has room for.",
        volumes,
        |volume| of(volume, volume.usage.map(|usage| usage.filesystem.inodes)),
    );
    text.gauges(
        "capsid_volume_inodes_used",
        "How many files and directories the volume holds.",
        volumes,
        |volume| {
            of(
                volume,
                volume.usage.map(|usage| usage.filesystem.inodes_used),
            )
        },
    );
    text.gauges(
        "capsid_volume_last_backup_seconds",
        "When the newest backup of the volume was taken, in seconds since 1970.",
        volumes,
        |volume| of(volume, volume.last_backup_at.map(UnixMillis::as_secs)),
    );
}

fn render(text: &mut Text, measures: &Measures, now: UnixMillis) {
    project_families(text, &measures.projects);
    function_families(text, &measures.functions, now);
    route_families(text, &measures.routes);
    durable_families(text, &measures.durables);
    ledger_families(text, &measures.ledgers);
    volume_families(text, &measures.volumes);
}

fn gpu_families(text: &mut Text, capacities: &[(NodeId, Capacity)]) {
    let gpus: Vec<(NodeId, &Gpu)> = capacities
        .iter()
        .flat_map(|(node, capacity)| capacity.gpus.iter().map(|gpu| (*node, gpu)))
        .collect();
    let mut counts: BTreeMap<(String, String, &str), u64> = BTreeMap::new();
    for (node, gpu) in &gpus {
        let state = match gpu.state {
            State::Ready if gpu.holder.is_some() => "held",
            State::Ready => "free",
            _ => gpu.state.kind().as_str(),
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

    let measured: Vec<_> = gpus
        .iter()
        .filter_map(|(node, gpu)| Some((node, gpu, gpu.used?)))
        .collect();
    let mut gauge = |name: &str, help: &str, value: fn(&Use) -> Option<u64>| {
        text.family(name, "gauge", help);
        for (node, gpu, used) in &measured {
            if let Some(value) = value(used) {
                let labels = vec![
                    ("node", node.to_string()),
                    ("gpu", gpu.uuid.clone()),
                    ("kind", gpu.kind.to_string()),
                ];
                text.sample(name, &labels, value);
            }
        }
    };
    gauge(
        "capsid_gpu_busy_percent",
        "How much of the time a GPU ran something.",
        |used| Some(used.busy_percent.into()),
    );
    gauge(
        "capsid_gpu_memory_used_mib",
        "Memory in use on a GPU.",
        |used| Some(used.memory_mib),
    );
    gauge("capsid_gpu_power_watts", "What a GPU draws.", |used| {
        used.watts.map(u64::from)
    });
    gauge(
        "capsid_gpu_temperature_celsius",
        "How hot a GPU is.",
        |used| used.celsius.map(u64::from),
    );
}

fn memory_families(text: &mut Text, capacities: &[(NodeId, Capacity)]) {
    let mut gauge = |name: &str, help: &str, value: fn(&Capacity) -> u64| {
        text.family(name, "gauge", help);
        for (node, capacity) in capacities {
            text.sample(name, &vec![("node", node.to_string())], value(capacity));
        }
    };
    gauge(
        "capsid_worker_memory_mib",
        "The memory of a worker that Capsid may use.",
        |capacity| capacity.memory_total_mib,
    );
    gauge(
        "capsid_worker_memory_reserved_mib",
        "The memory of a worker that its instances have for sure.",
        |capacity| capacity.memory_reserved_mib,
    );
    gauge(
        "capsid_worker_memory_granted_mib",
        "The memory of a worker that its instances have now beyond what they reserved.",
        |capacity| capacity.memory_granted_mib,
    );
}

fn backup_families(text: &mut Text, backups: Option<&OffsiteStatus>) {
    let last = backups.and_then(|backups| backups.last.as_ref());
    text.gauges(
        "capsid_cluster_backup_failed",
        "Whether the last try to back up the cluster failed.",
        backups.as_slice(),
        |backups| vec![(Vec::new(), u8::from(backups.failed).to_string())],
    );
    text.gauges(
        "capsid_cluster_last_backup_seconds",
        "When the newest backup of the cluster was made, in seconds since 1970.",
        last.as_slice(),
        |last| vec![(Vec::new(), last.name.at.as_secs().to_string())],
    );
    text.gauges(
        "capsid_cluster_backup_size_bytes",
        "What the files of the newest backup take together.",
        last.as_slice(),
        |last| vec![(Vec::new(), last.bytes.to_string())],
    );
    text.gauges(
        "capsid_cluster_backup_missing_files",
        "Files that the newest backup lacks because no host had them.",
        last.as_slice(),
        |last| vec![(Vec::new(), last.missing.to_string())],
    );
}

fn render_cluster(
    text: &mut Text,
    gauges: &Gauges,
    requests: &BTreeMap<(String, u16), u64>,
    now: UnixMillis,
) {
    text.family(
        "capsid_restore_held",
        "gauge",
        "Whether a restored state waits for `capsid cluster snapshot accept`.",
    );
    text.sample(
        "capsid_restore_held",
        &Vec::new(),
        u8::from(gauges.restore_held),
    );
    backup_families(text, gauges.backups.as_ref());
    text.family(
        "capsid_worker_online",
        "gauge",
        "Whether a controller hears from a worker.",
    );
    for (node, online) in &gauges.workers {
        let labels = vec![("node", node.to_string())];
        text.sample("capsid_worker_online", &labels, u8::from(*online));
    }

    memory_families(text, &gauges.capacities);
    text.family(
        "capsid_edge_address_announced",
        "gauge",
        "Whether an edge has a shared address.",
    );
    for AddressInspection { address, edges } in &gauges.addresses {
        for (node, status) in edges {
            let labels = vec![
                ("address", address.name.to_string()),
                ("node", node.to_string()),
            ];
            let announced = status.state == AddressState::Announced;
            text.sample(
                "capsid_edge_address_announced",
                &labels,
                u8::from(announced),
            );
        }
    }

    gpu_families(text, &gauges.capacities);
    text.family(
        "capsid_gpu_waiting",
        "gauge",
        "Instances that wait for a worker, by the kinds of GPU they ask for.",
    );
    for (kinds, wait) in &gauges.gpu_waits {
        text.sample(
            "capsid_gpu_waiting",
            &vec![("kinds", kinds.clone())],
            wait.requests,
        );
    }

    text.family(
        "capsid_gpu_oldest_wait_seconds",
        "gauge",
        "How long the first of them has waited.",
    );
    for (kinds, wait) in &gauges.gpu_waits {
        text.sample(
            "capsid_gpu_oldest_wait_seconds",
            &vec![("kinds", kinds.clone())],
            now.duration_since(wait.since).as_secs(),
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
