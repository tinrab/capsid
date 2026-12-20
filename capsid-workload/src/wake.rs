use capsid_controller::Context;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::Result;
use capsid_model::{
    Instance,
    load::Wakes,
    workload::{Lifecycle, Workload},
};
use capsid_relocation::wake::wake_or_explain;

use crate::publishers::{self, publishes};

// Wakes the sandboxes that callers wait for, at the edge, on a published port,
// or in a private network.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for instance in context.store.list_asleep()? {
        if let Err(error) = wake_for_callers(context, &instance) {
            diagnostic::error!("waking {}: {}", instance.id, error.report());
        }
    }
    Ok(())
}

fn wake_for_callers(context: &mut Context<'_>, instance: &Instance) -> Result<()> {
    let called = if let Some(workload) = context.store.replica_workload(instance.id)? {
        workload.state == Lifecycle::Active && waited_for(context, &workload)?
    } else {
        let commits = context.store.commits();
        let wakes = Wakes::Instance(instance.id);
        commits.loads().calls_waiting(wakes, context.now) > 0
    };
    if called {
        wake_or_explain(context, instance)?;
    }
    Ok(())
}

fn waited_for(context: &Context<'_>, workload: &Workload) -> Result<bool> {
    let commits = context.store.commits();
    let revision = context.store.find_workload_revision(workload.revision)?;
    if publishes(workload, &revision) {
        publishers::read_load(
            context.root,
            &commits,
            workload.id,
            context.wall,
            context.now,
        )?;
    }
    Ok(commits.loads().waiting(workload.id, context.now) > 0)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, process, time::Instant};

    use capsid_authority::Order;
    use capsid_cluster_registry::testing::online_worker;
    use capsid_controller::{Core, testing};
    use capsid_core::{files, testing::Result, units::MINUTE_MS};
    use capsid_host::StateRoot;
    use capsid_model::{
        DesiredState, NodeId, RequestId,
        load::{Calls, Load, Reporter},
        time::UnixMillis,
        versions,
    };
    use capsid_placement::node::{Ingress, Report};
    use capsid_publication::{ConnectionMetrics, Snapshot};
    use capsid_store::testing::{candidate, new_instance, node, sleepers, small_spec};

    use super::*;

    // The worker of the fixtures, which takes connections from outside.
    fn online(root: &StateRoot, core: &Core) -> Result {
        let ingress = Ingress::Direct {
            version: versions::CLUSTER_PROTOCOL,
            endpoint: "127.0.0.2:9000".parse()?,
        };
        let report = Report {
            ingress: Some(ingress),
            ..candidate(node()).report
        };
        online_worker(root, &core.store, report)?;
        Ok(())
    }

    // A core whose one service sleeps, with a published port.
    fn asleep(root: &StateRoot) -> Result<(Core, Workload, Instance)> {
        let mut core = testing::core(root)?;
        online(root, &core)?;
        let spec = serde_json::from_value(serde_json::json!({
            "name": "web", "kind": "service", "image": "hello", "egress": "none",
            "sleep_after_ms": 10 * MINUTE_MS, "published_ports": ["127.0.0.1:18080:8080"],
        }))?;
        let (workload, instance) = sleepers::service(&mut core.store, spec)?;
        let instance = sleepers::fall_asleep(&mut core.store, &instance)?;
        Ok((core, workload, instance))
    }

    fn woken(core: &mut Core, before: &Instance) -> Result<bool> {
        poll(&mut core.context()?)?;
        let current = core.store.find_instance(before.id)?;
        Ok(current.desired == DesiredState::Running && current.attempt != before.attempt)
    }

    #[test]
    fn test_any_number_of_callers_start_one_wake() -> Result {
        let root = tempfile::tempdir()?;
        let (mut core, workload, instance) = asleep(&StateRoot::new(root.path()))?;
        assert!(!woken(&mut core, &instance)?);
        for _ in 0..2 {
            let calls = Calls {
                waiting: BTreeMap::from([(Wakes::Workload(workload.id), 500)]),
                active: BTreeMap::new(),
            };
            let commits = core.store.commits();
            commits
                .loads()
                .record_calls(NodeId::new(), calls, Instant::now());
        }

        assert!(woken(&mut core, &instance)?);
        let waking = core.store.find_instance(instance.id)?;
        assert!(woken(&mut core, &instance)?);
        assert_eq!(
            core.store.find_instance(instance.id)?.attempt,
            waking.attempt
        );
        Ok(())
    }

    #[test]
    fn test_a_connection_held_for_a_plain_sandbox_wakes_it() -> Result {
        let root = tempfile::tempdir()?;
        let mut core = testing::core(&StateRoot::new(root.path()))?;
        online(&core.root, &core)?;
        let spec = small_spec("box");
        let created = core
            .store
            .create_instance(new_instance(RequestId::new(), spec))?;
        let instance = sleepers::observe_running(&mut core.store, &created.instance)?;
        let instance = sleepers::fall_asleep(&mut core.store, &instance)?;
        assert!(!woken(&mut core, &instance)?);
        let calls = Calls {
            waiting: BTreeMap::from([(Wakes::Instance(instance.id), 1)]),
            active: BTreeMap::new(),
        };
        let commits = core.store.commits();
        commits
            .loads()
            .record_calls(NodeId::new(), calls, Instant::now());
        assert!(woken(&mut core, &instance)?);
        Ok(())
    }

    #[test]
    fn test_a_connection_at_a_proxy_wakes_its_service() -> Result {
        let root = tempfile::tempdir()?;
        let (mut core, workload, instance) = asleep(&StateRoot::new(root.path()))?;
        let load = Load {
            waiting: 1,
            ..Load::default()
        };
        let reporter = Reporter::Proxy {
            node: NodeId::new(),
        };
        let order = Order {
            run: 1,
            sequence: 1,
        };
        let commits = core.store.commits();
        commits
            .loads()
            .record(workload.id, reporter, order, load, Instant::now());
        assert!(woken(&mut core, &instance)?);
        Ok(())
    }

    #[test]
    fn test_a_connection_at_the_publisher_wakes_its_service() -> Result {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path());
        let (mut core, workload, instance) = asleep(&state)?;
        files::private_directory(&state.publisher(workload.id))?;
        let snapshot = Snapshot {
            metrics: Some(ConnectionMetrics {
                schema_version: versions::STATE_RECORD,
                collected_at: UnixMillis::now(),
            }),
            schema_version: versions::STATE_RECORD,
            workload: workload.id,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(process::id())?,
            generation: 1,
            bound: true,
            targets: Vec::new(),
            admission: 0,
            waiting: 1,
            connections: BTreeMap::new(),
            error: None,
        };
        capsid_host::atomic_json(&state.publisher(workload.id).status(), &snapshot)?;
        assert!(woken(&mut core, &instance)?);
        Ok(())
    }
}
