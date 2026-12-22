use std::collections::BTreeMap;

use capsid_core::{
    Category, len_u64,
    testing::Result,
    units::{KIB, MIB},
};
use capsid_database::records;
use capsid_host::secret::Keyring;
use capsid_model::{
    InstanceSpec, LedgerId, NodeId, RequestId, Runtime, Standby, Valid,
    cluster::Labels,
    drain::{Blocker, DrainRequest},
    event::{Detail, Kind},
    ledger::{
        Access, LEDGER_GONE_MS, LedgerReport, LedgerSettled, LedgerUse, MAX_LEDGERS, REPLICAS,
        SegmentReason, Writer,
    },
    private_network::LedgerRoute,
    profile::{Ceiling, LimitsUpdate},
    project::Limit,
    time::UnixMillis,
    usage::{Meter, Query},
};

use crate::{
    ControllerStore, EventFilter, WorkerContact,
    controller::ledgers::*,
    scope::Scope,
    testing::{self, limited_project, new_instance, valid_name},
};

fn spec(name: &str) -> Spec {
    Spec {
        name: valid_name(name),
        max_mib: None,
        spread: None,
        keep_snapshots: None,
    }
}

fn now() -> UnixMillis {
    UnixMillis::from_ms(1_000)
}

fn workers(count: usize) -> Vec<NodeId> {
    let mut nodes: Vec<NodeId> = (0..count).map(|_| NodeId::new()).collect();
    nodes.sort();
    nodes
}

fn contact(node: NodeId) -> WorkerContact {
    WorkerContact {
        node,
        online: true,
        silent_ms: 0,
        labels: Labels::default(),
        ingress: true,
    }
}

fn zoned(node: NodeId, zone: &str) -> Result<WorkerContact> {
    Ok(WorkerContact {
        labels: format!("zone={zone}").parse()?,
        ..contact(node)
    })
}

fn online(nodes: &[NodeId]) -> Vec<WorkerContact> {
    nodes.iter().map(|node| contact(*node)).collect()
}

fn silent(node: NodeId, silent_ms: u64) -> WorkerContact {
    WorkerContact {
        node,
        online: false,
        silent_ms,
        labels: Labels::default(),
        ingress: true,
    }
}

fn create(store: &mut ControllerStore, name: &str) -> Result<Ledger> {
    Ok(store.create_ledger(RequestId::new(), Valid::create(spec(name))?, now())?)
}

fn settle(store: &mut ControllerStore, ledger: LedgerId, end: u64) -> Result<Ledger> {
    let current = store.find_ledger(ledger.to_string())?;
    let sequencer = current.sequencer.ok_or("no sequencer")?;
    store.settle_ledgers(
        sequencer,
        &[LedgerSettled {
            ledger,
            generation: current.generation,
            end,
        }],
        now(),
    )?;
    Ok(store.find_ledger(ledger.to_string())?)
}

#[test]
fn test_create_and_remove_replay_and_reject_reused_request_ids() -> Result {
    let mut store = testing::store()?;
    let request = RequestId::new();
    let ledger = store.create_ledger(request, Valid::create(spec("tasks"))?, now())?;
    assert_eq!(ledger.max_mib, DEFAULT_MAX_MIB);
    assert_eq!(
        store.create_ledger(request, Valid::create(spec("tasks"))?, now())?,
        ledger
    );
    assert!(matches!(
        store.create_ledger(request, Valid::create(spec("other"))?, now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        store.create_ledger(RequestId::new(), Valid::create(spec("tasks"))?, now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.find_ledger("tasks")?, ledger);

    let removal = RequestId::new();
    let removed = store.remove_ledger("tasks", removal, now())?;
    assert_eq!(removed.state, State::Removed);
    assert_eq!(store.remove_ledger("tasks", removal, now())?, removed);
    assert!(store.find_ledger("tasks").is_err());
    assert_ne!(create(&mut store, "tasks")?.id, ledger.id);
    Ok(())
}

#[test]
fn test_a_ledger_gets_up_to_three_replicas_with_the_sequencer_first() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    store.assign_ledgers(now(), &[])?;
    let waiting = store.find_ledger("tasks")?;
    assert_eq!(waiting.generation, 0);
    assert!(
        waiting
            .waiting
            .is_some_and(|reason| reason.contains("no live worker"))
    );

    for count in 1..=4 {
        let mut store = testing::store()?;
        let ledger = create(&mut store, "tasks")?.id;
        let nodes = workers(count);
        store.assign_ledgers(now(), &online(&nodes))?;
        let assigned = store.find_ledger(ledger.to_string())?;
        assert_eq!(assigned.generation, 1);
        assert_eq!(assigned.replicas.len(), count.min(3));
        assert_eq!(assigned.sequencer, assigned.replicas.first().copied());
        assert_eq!(assigned.previous, Vec::<NodeId>::new());
        let settled = settle(&mut store, ledger, 0)?;
        assert_eq!(settled.waiting, None);
        assert_eq!(settled.segments.len(), 1);
        assert_eq!(settled.segments[0].first, 1);
        // Nothing changes while the workers do not.
        store.assign_ledgers(now(), &online(&nodes))?;
        assert_eq!(store.find_ledger(ledger.to_string())?, settled);
    }
    let _ = ledger;
    Ok(())
}

#[test]
fn test_a_worker_that_only_reaches_its_controller_keeps_no_replicas() -> Result {
    let mut store = testing::store()?;
    create(&mut store, "tasks")?;
    let nodes = workers(3);
    let mut contacts = online(&nodes);
    contacts[0].ingress = false;
    store.assign_ledgers(now(), &contacts)?;
    let assigned = store.find_ledger("tasks")?;
    assert_eq!(assigned.replicas.len(), 2);
    assert!(!assigned.replicas.contains(&nodes[0]));
    Ok(())
}

#[test]
fn test_replicas_spread_over_zones() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            spread: Some("zone".to_owned()),
            ..spec("tasks")
        })?,
        now(),
    )?;
    let nodes = workers(5);
    let zones = ["a", "a", "b", "b", "c"];
    let contacts = nodes
        .iter()
        .zip(zones)
        .map(|(node, zone)| zoned(*node, zone))
        .collect::<Result<Vec<_>>>()?;
    store.assign_ledgers(now(), &contacts)?;
    let ledger = store.find_ledger("tasks")?;
    let mut chosen: Vec<&str> = ledger
        .replicas
        .iter()
        .filter_map(|node| nodes.iter().position(|known| known == node))
        .map(|position| zones[position])
        .collect();
    chosen.sort_unstable();
    assert_eq!(chosen, ["a", "b", "c"]);
    Ok(())
}

#[test]
fn test_a_lost_sequencer_moves_after_the_gone_time_and_keeps_previous() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let first = settle(&mut store, ledger, 0)?;
    let sequencer = first.sequencer.ok_or("no sequencer")?;

    let mut contacts: Vec<WorkerContact> = online(&nodes)
        .into_iter()
        .filter(|contact| contact.node != sequencer)
        .collect();
    contacts.push(silent(sequencer, LEDGER_GONE_MS - 1));
    store.assign_ledgers(now(), &contacts)?;
    let held = store.find_ledger("tasks")?;
    assert_eq!(held.generation, 1);
    assert!(
        held.waiting
            .is_some_and(|reason| reason.contains("out of contact"))
    );

    contacts.pop();
    contacts.push(silent(sequencer, LEDGER_GONE_MS));
    store.assign_ledgers(now(), &contacts)?;
    let moved = store.find_ledger("tasks")?;
    assert_eq!(moved.generation, 2);
    assert_ne!(moved.sequencer, Some(sequencer));
    assert!(!moved.replicas.contains(&sequencer));
    assert_eq!(moved.replicas.len(), 3);
    assert_eq!(moved.previous, first.replicas);

    // A settle for the old generation changes nothing.
    store.settle_ledgers(
        sequencer,
        &[LedgerSettled {
            ledger,
            generation: 1,
            end: 9,
        }],
        now(),
    )?;
    assert_eq!(store.find_ledger("tasks")?, moved);

    let settled = settle(&mut store, ledger, 7)?;
    assert_eq!(settled.previous, Vec::<NodeId>::new());
    assert_eq!(settled.segments.len(), 2);
    assert_eq!(settled.segments[0].end, Some(7));
    assert_eq!(settled.segments[1].first, 8);
    assert_eq!(settled.segments[1].generation, 2);
    Ok(())
}

#[test]
fn test_a_ledger_waits_without_a_majority_of_its_replicas() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let first = settle(&mut store, ledger, 0)?;
    let mut contacts = vec![contact(nodes[3])];
    for node in &first.replicas[1..] {
        contacts.push(silent(*node, LEDGER_GONE_MS));
    }
    contacts.push(contact(first.replicas[0]));
    store.assign_ledgers(now(), &contacts)?;
    let waiting = store.find_ledger("tasks")?;
    assert_eq!(waiting.generation, 1);
    assert!(
        waiting
            .waiting
            .is_some_and(|reason| reason.contains("majority"))
    );
    Ok(())
}

#[test]
fn test_forget_drops_a_worker_from_every_ledger() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(3);
    store.assign_ledgers(now(), &online(&nodes))?;
    let tx = store.connection.write()?;
    forget(&tx, nodes[1])?;
    tx.commit()?;
    let forgotten = store.find_ledger(ledger.to_string())?;
    assert!(!forgotten.replicas.contains(&nodes[1]));

    // Forgetting the sequencer's worker leaves the ledger without a route
    // until the next pass, and its replicas hold on to their entries.
    let sequencer = forgotten.sequencer.ok_or("no sequencer")?;
    let tx = store.connection.write()?;
    forget(&tx, sequencer)?;
    let keeper = forgotten
        .replicas
        .iter()
        .copied()
        .find(|node| *node != sequencer)
        .ok_or("no other replica")?;
    let (routes, held) = ledger_routes(&tx, keeper)?;
    assert_eq!(routes, Vec::<LedgerRoute>::new());
    assert_eq!(held, vec![ledger]);
    Ok(())
}

fn bound_spec(name: &str, bindings: Vec<Binding>) -> InstanceSpec {
    InstanceSpec {
        datasets: Vec::new(),
        tags: Default::default(),
        image_mib: 0,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        buckets: Vec::new(),
        kms: Default::default(),
        ca: Default::default(),
        ledgers: bindings,
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: valid_name(name),
        image: testing::image_id('0'),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
    }
}

fn binding(name: &str, access: Access) -> Binding {
    Binding {
        name: valid_name(name),
        access,
        ledger: None,
    }
}

#[test]
fn test_bound_ledgers_cannot_be_removed_and_missing_ledgers_cannot_be_bound() -> Result {
    let mut store = testing::store()?;
    create(&mut store, "tasks")?;
    assert!(matches!(
        store.create_instance(new_instance(
            RequestId::new(),
            bound_spec("missing", vec![binding("absent", Access::Read)])
        )),
        Err(ref error) if error.is_not_found()
    ));
    store.create_instance(new_instance(
        RequestId::new(),
        bound_spec("agent", vec![binding("tasks", Access::Read)]),
    ))?;
    assert!(matches!(
        store.remove_ledger("tasks", RequestId::new(), now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_routes_name_keepers_and_the_workers_of_bound_sandboxes() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let client = testing::node();
    let mut nodes = workers(3);
    nodes.retain(|node| *node != client);
    store.assign_ledgers(now(), &online(&nodes))?;
    let assigned = settle(&mut store, ledger, 0)?;
    let instance = store
        .create_instance(new_instance(
            RequestId::new(),
            bound_spec("agent", vec![binding("tasks", Access::Append)]),
        ))?
        .instance;
    assert_eq!(instance.worker, client);

    let tx = store.connection.write()?;
    let (keeper, _) = ledger_routes(&tx, assigned.replicas[0])?;
    assert_eq!(keeper.len(), 1);
    assert!(!keeper[0].call_only);
    assert!(keeper[0].settled);
    assert_eq!(keeper[0].clients, vec![client]);
    let (caller, _) = ledger_routes(&tx, client)?;
    assert_eq!(caller.len(), 1);
    assert!(caller[0].call_only);
    let (stranger, held) = ledger_routes(&tx, NodeId::new())?;
    assert_eq!(stranger, Vec::<LedgerRoute>::new());
    assert_eq!(held, Vec::<LedgerId>::new());
    drop(tx);

    // A report from the sequencer names the holder, which routes carry.
    let sequencer = assigned.sequencer.ok_or("no sequencer")?;
    let holder = Writer::Attempt {
        instance: instance.id,
        attempt: instance.attempt,
    };
    let report = LedgerReport {
        sequence: 1,
        ledgers: vec![LedgerUse {
            ledger,
            generation: assigned.generation,
            first: 1,
            next: 4,
            epoch: 1,
            holder: Some(holder),
            stored_bytes: 100,
            snapshots: Vec::new(),
            appends: 3,
            append_bytes: 30,
        }],
    };
    store.report_ledgers(sequencer, &report, now())?;
    let reported = store.find_ledger("tasks")?;
    assert_eq!(reported.stored_bytes(), 100);
    // Another worker's word, or the same report again, is not taken.
    store.report_ledgers(nodes[2], &report, now())?;
    assert_eq!(store.find_ledger("tasks")?, reported);
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, client)?;
    assert_eq!(routes[0].holder.map(|holder| holder.writer), Some(holder));
    Ok(())
}

// Each new generation is an event with its reason, and a drain moves a
// ledger off the worker and holds the drain until it has.
#[test]
fn test_new_generations_are_events_and_a_drain_waits_for_the_move() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let first = settle(&mut store, ledger, 0)?;
    let sequencer = first.sequencer.ok_or("no sequencer")?;

    store.drain_node(
        sequencer,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        now(),
    )?;
    let blockers = store.inspect_node_drain(sequencer, now())?.blockers;
    assert!(
        blockers
            .iter()
            .any(|blocker| matches!(blocker, Blocker::Ledger { ledger: id, .. } if *id == ledger))
    );

    store.assign_ledgers(now(), &online(&nodes))?;
    let moved = store.find_ledger("tasks")?;
    assert_ne!(moved.sequencer, Some(sequencer));
    assert!(!moved.replicas.contains(&sequencer));
    // The drain still waits for the new sequencer to settle.
    assert!(
        !store
            .inspect_node_drain(sequencer, now())?
            .blockers
            .is_empty()
    );
    settle(&mut store, ledger, 0)?;
    assert!(
        store
            .inspect_node_drain(sequencer, now())?
            .blockers
            .is_empty()
    );

    let page = store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![Kind::Ledger],
        name: None,
        limit: 100,
    })?;
    let moves: Vec<(SegmentReason, u64)> = page
        .events
        .iter()
        .flat_map(|event| &event.details)
        .filter_map(|detail| match detail {
            Detail::SegmentMoved {
                reason, generation, ..
            } => Some((*reason, *generation)),
            _ => None,
        })
        .collect();
    assert_eq!(
        moves,
        [(SegmentReason::Assign, 1), (SegmentReason::Drain, 2)]
    );
    Ok(())
}

// A sequencer's reports meter appends and what the ledger stores, which the
// project's `ledger_mib` quota counts and, past it, the routes say; the
// profile's ceilings bound what a ledger may store and reach its routes.
#[test]
fn test_reports_meter_appends_and_fill_the_quota_and_ceilings_reach_routes() -> Result {
    let mut store = testing::store()?;
    let team = limited_project(&mut store, "team", vec![(Limit::LedgerMib, Some(2))])?;
    store.set_scope(Scope::Project(team.id));
    store.restrict_project(&LimitsUpdate {
        ceilings: vec![
            (Ceiling::LedgerStorageMib, Some(512)),
            (Ceiling::LedgerBatchKib, Some(64)),
            (Ceiling::LedgerAppendRate, Some(5000)),
        ],
        ..LimitsUpdate::default()
    })?;
    let refused = store.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            max_mib: Some(1024),
            ..spec("big")
        })?,
        now(),
    );
    assert_eq!(
        refused.err().map(|error| error.category()),
        Some(Category::PermissionDenied)
    );
    let created = create(&mut store, "tasks")?;
    assert_eq!(created.max_mib, 512);

    let nodes = workers(1);
    store.assign_ledgers(now(), &online(&nodes))?;
    let ledger = settle(&mut store, created.id, 0)?;
    let sequencer = ledger.sequencer.ok_or("no sequencer")?;
    let report = |sequence, stored_bytes| LedgerReport {
        sequence,
        ledgers: vec![LedgerUse {
            ledger: ledger.id,
            generation: ledger.generation,
            first: 1,
            next: 5,
            epoch: 0,
            holder: None,
            stored_bytes,
            snapshots: Vec::new(),
            appends: 4,
            append_bytes: 2 * MIB,
        }],
    };
    store.report_ledgers(sequencer, &report(1, MIB), now())?;
    // The same report again, as after a lost answer, counts nothing more.
    store.report_ledgers(sequencer, &report(1, MIB), now())?;
    assert_eq!(store.project_usage(team.id)?.ledger_mib, 1);
    let measures = store.measures(Scope::All)?;
    assert_eq!(
        (
            measures.ledgers[0].appends,
            measures.ledgers[0].append_bytes
        ),
        (4, 2 * MIB)
    );
    let totals = store.usage_totals(Scope::Project(team.id), &Query::default())?;
    let total = |meter| {
        totals
            .iter()
            .find(|total| total.meter == meter)
            .map(|total| total.milli)
    };
    assert_eq!(total(Meter::LedgerAppends), Some(4000));
    assert_eq!(total(Meter::LedgerAppendMib), Some(2000));

    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, sequencer)?;
    assert!(!routes[0].storage_full);
    assert_eq!(routes[0].max_bytes, 512 * MIB);
    assert_eq!(routes[0].batch_bytes, 64 * KIB);
    assert_eq!(routes[0].append_rate, 5000);
    // A ceiling no level sets is Capsid's own value.
    assert_eq!(routes[0].snapshot_bytes, 256 * MIB);
    drop(tx);

    store.report_ledgers(sequencer, &report(2, 2 * MIB), now())?;
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, sequencer)?;
    assert!(routes[0].storage_full);
    assert!(routes[0].spent.is_none());
    drop(tx);

    // A budget on appends, used up at the last sample, refuses more.
    store.restrict_project(&LimitsUpdate {
        budgets: Some(vec!["ledger_appends=1/day".parse()?]),
        ..LimitsUpdate::default()
    })?;
    store.sample_usage(now(), &BTreeMap::new())?;
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, sequencer)?;
    assert!(
        routes[0]
            .spent
            .as_deref()
            .is_some_and(|reason| reason.contains("ledger_appends"))
    );
    Ok(())
}

// The rows go in as one transaction; creating each through its request
// would only test the requests again.
#[test]
fn test_the_cluster_holds_max_ledgers_spread_over_its_workers() -> Result {
    let mut store = testing::store()?;
    let first = create(&mut store, "shard-0")?;
    let tx = store.connection.write()?;
    for number in 1..MAX_LEDGERS {
        let ledger = Ledger {
            id: LedgerId::new(),
            name: valid_name(format!("shard-{number}")),
            ..first.clone()
        };
        insert(&tx, &ledger)?;
    }

    tx.commit()?;
    let refused = store.create_ledger(RequestId::new(), Valid::create(spec("one-more"))?, now());
    assert!(matches!(
        refused,
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    let nodes = workers(5);
    store.assign_ledgers(now(), &online(&nodes))?;
    let ledgers = store.list_ledgers()?;
    assert_eq!(len_u64(ledgers.len()), MAX_LEDGERS);
    assert!(
        ledgers
            .iter()
            .all(|ledger| ledger.replicas.len() == REPLICAS)
    );
    let tx = store.connection.write()?;
    let (routes, held) = ledger_routes(&tx, nodes[0])?;
    assert_eq!(held, Vec::<LedgerId>::new());
    assert!(len_u64(routes.len()) > MAX_LEDGERS / len_u64(nodes.len()));
    Ok(())
}

#[test]
fn test_a_fork_copies_its_sources_limits_and_copies_until_finished() -> Result {
    let mut store = testing::store()?;
    let source = store.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            max_mib: Some(64),
            keep_snapshots: Some(4),
            ..spec("orders")
        })?,
        now(),
    )?;
    let name = valid_name("orders-copy");
    let request = RequestId::new();
    let fork = store.fork_ledger(request, source.id, &name, 7, now())?;
    assert_eq!((fork.max_mib, fork.keep_snapshots), (64, 4));
    assert_eq!(
        fork.fork,
        Some(Fork {
            source: source.id,
            at: 7
        })
    );
    let joined = RequestId::new();
    // The same fork again goes on with the same ledger; another one under
    // the name is refused.
    assert_eq!(
        store.fork_ledger(request, source.id, &name, 7, now())?,
        fork
    );
    assert_eq!(store.fork_ledger(joined, source.id, &name, 7, now())?, fork);
    let other = store.fork_ledger(RequestId::new(), source.id, &name, 6, now());
    assert!(matches!(other, Err(ref error) if error.category() == Category::Conflict));

    let nodes = workers(3);
    store.assign_ledgers(now(), &online(&nodes))?;
    let assigned = store.find_ledger(fork.id)?;
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, assigned.replicas[0])?;
    let route = routes
        .iter()
        .find(|route| route.ledger == fork.id)
        .ok_or("no route for the fork")?;
    assert!(route.copying);
    drop(tx);

    let finished = store.finish_fork(fork.id, now())?;
    assert_eq!(finished.fork, None);
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, assigned.replicas[0])?;
    assert!(routes.iter().all(|route| !route.copying));
    drop(tx);
    let again = store.fork_ledger(RequestId::new(), source.id, &name, 7, now());
    assert!(matches!(again, Err(ref error) if error.category() == Category::Conflict));
    // A request that found the unfinished fork is still answered with it, also
    // once its source is gone.
    store.remove_ledger(source.id, RequestId::new(), now())?;
    assert_eq!(
        store.fork_ledger(joined, source.id, &name, 7, now())?.id,
        fork.id
    );
    Ok(())
}

#[test]
fn test_an_accepted_ledger_is_answered_again_after_its_limits_were_lowered() -> Result {
    let mut store = testing::store()?;
    let team = limited_project(&mut store, "team", Vec::new())?;
    store.set_scope(Scope::Project(team.id));
    let big = || {
        Valid::create(Spec {
            max_mib: Some(1024),
            ..spec("big")
        })
    };
    let request = RequestId::new();
    let ledger = store.create_ledger(request, big()?, now())?;
    store.restrict_project(&LimitsUpdate {
        ceilings: vec![(Ceiling::LedgerStorageMib, Some(512))],
        ..LimitsUpdate::default()
    })?;
    assert_eq!(store.create_ledger(request, big()?, now())?, ledger);
    assert!(matches!(
        store.create_ledger(RequestId::new(), big()?, now()),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));
    Ok(())
}

#[test]
fn test_a_ledger_key_goes_only_to_its_keepers_and_is_sealed_once_a_keyring_exists() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes))?;
    let keeper = store.find_ledger("tasks")?.replicas[0];
    let stranger = nodes
        .iter()
        .copied()
        .find(|node| {
            !store
                .find_ledger("tasks")
                .is_ok_and(|found| found.keeps(*node))
        })
        .ok_or("every worker keeps the ledger")?;

    let none = Keyring::default();
    let key = store.ledger_key(&none, keeper, ledger)?;
    assert_eq!(
        store.ledger_key(&none, keeper, ledger)?.expose(),
        key.expose()
    );
    assert!(matches!(
        store.ledger_key(&none, stranger, ledger),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));
    // Without a keyring it is kept plain until one exists.
    assert_eq!(store.keyring_status(&none)?.ledger_keys_to_rewrap, 1);

    let unsealed = testing::keyring(&mut store)?;
    store.rewrap_keyring(&unsealed.root()?)?;
    assert_eq!(store.keyring_status(&unsealed)?.ledger_keys_to_rewrap, 0);
    assert_eq!(
        store.ledger_key(&unsealed, keeper, ledger)?.expose(),
        key.expose()
    );
    assert!(
        store
            .ledger_key(&Keyring::default(), keeper, ledger)
            .is_err()
    );

    store.remove_ledger("tasks", RequestId::new(), now())?;
    assert!(store.ledger_key(&unsealed, keeper, ledger).is_err());
    let left: u64 = records::count(&store.connection, "SELECT COUNT(*) FROM ledger_keys", [])?;
    assert_eq!(left, 0);
    Ok(())
}
