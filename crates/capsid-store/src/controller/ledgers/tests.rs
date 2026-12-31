use capsid_core::{Category, testing::Result};
use capsid_database::records;
use capsid_host::secret::Keyring;
use capsid_model::{
    InstanceSpec, LedgerId, NodeId, RequestId, Valid,
    drain::{Blocker, DrainRequest},
    execution::{HeldLedger, Inventory},
    ledger::{
        Access, LEDGER_GONE_MS, LedgerReport, LedgerSettled, LedgerStopped, LedgerUse, Recovering,
        Writer,
    },
    private_network::LedgerRoute,
    time::UnixMillis,
};

use crate::{
    ControllerStore, WorkerContact,
    controller::ledgers::*,
    testing::{self, contact, new_instance, online, silent, valid_name},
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

fn report(store: &mut ControllerStore, sequencer: NodeId, ledger: &Ledger, next: u64) -> Result {
    let report = LedgerReport {
        sequence: 1,
        ledgers: vec![LedgerUse {
            ledger: ledger.id,
            generation: ledger.generation,
            first: 1,
            next,
            epoch: 0,
            holder: None,
            stored_bytes: 0,
            snapshots: Vec::new(),
            damaged: Vec::new(),
            appends: 0,
            append_bytes: 0,
        }],
    };
    Ok(store.report_ledgers(sequencer, &report, now())?)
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
fn test_a_ledger_that_misses_entries_stays_stopped_until_it_is_reopened() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let first = settle(&mut store, ledger, 0)?;
    let sequencer = first.sequencer.ok_or("no sequencer")?;
    report(&mut store, sequencer, &first, 8)?;

    // The next sequencer has to find what this one reported.
    let mut contacts = online(&nodes);
    contacts.retain(|contact| contact.node != sequencer);
    contacts.push(silent(sequencer, LEDGER_GONE_MS));
    store.assign_ledgers(now(), &contacts)?;
    let moved = store.find_ledger("tasks")?;
    let next = moved.sequencer.ok_or("no sequencer")?;
    let route = |store: &mut ControllerStore| -> Result<LedgerRoute> {
        let tx = store.connection.write()?;
        Ok(ledger_routes(&tx, next)?.routes.remove(0))
    };
    let asked = route(&mut store)?;
    assert_eq!((asked.reached, asked.reopen), (7, false));

    let stopped = [LedgerStopped {
        ledger,
        generation: moved.generation,
        reason: "entries 6 and 7 are missing".to_owned(),
    }];
    store.stop_ledgers(next, &stopped, now())?;
    store.assign_ledgers(now(), &contacts)?;
    let found = store.find_ledger("tasks")?;
    assert_eq!(found.generation, moved.generation);
    assert_eq!(route(&mut store)?.stopped, Some(stopped[0].reason.clone()));

    let reopened = store.reopen_ledger("tasks", now())?;
    assert_eq!(reopened.generation, moved.generation + 1);
    assert!(route(&mut store)?.reopen);
    let settled = settle(&mut store, ledger, 5)?;
    assert_eq!((settled.stopped, settled.reopening), (None, false));
    assert_eq!(settled.segments[0].end, Some(5));
    assert_eq!(settled.segments[1].first, 6);
    Ok(())
}

// The replicas moved from the first three workers to the others after the state
// that is restored. The first three have nothing left, and would start the
// ledger empty.
#[test]
fn test_a_restored_leader_waits_for_the_workers_that_have_the_newest_replicas() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(6);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let known = settle(&mut store, ledger, 0)?;
    let tx = store.connection.write()?;
    let restored = Ledger {
        generation: known.generation + 1_000,
        recovering: Some(Recovering {
            generation: known.generation,
            confirmed: Vec::new(),
        }),
        ..known.clone()
    };
    update(&tx, &restored, now())?;
    tx.commit()?;
    let contacts = online(&nodes);
    let answer =
        |store: &mut ControllerStore, node: NodeId, ledgers: Vec<HeldLedger>| -> Result<Ledger> {
            let inventory = Inventory {
                ledgers,
                ..Inventory::default()
            };
            assert!(store.worker_unadopted(node, None)?.is_some());
            store.adopt_worker(node, None, &inventory, now())?;
            store.assign_ledgers(now(), &contacts)?;
            Ok(store.find_ledger("tasks")?)
        };
    for node in &nodes[..3] {
        let waiting = answer(&mut store, *node, Vec::new())?;
        assert_eq!(waiting.recovering, restored.recovering);
    }

    let held = HeldLedger {
        ledger,
        generation: known.generation + 2,
        sequencer: nodes[4],
        replicas: nodes[3..].to_vec(),
        previous: Vec::new(),
    };
    let one = answer(&mut store, nodes[3], vec![held.clone()])?;
    assert!(one.recovering.is_some() && one.waiting.is_some());
    let found = answer(&mut store, nodes[4], vec![held.clone()])?;
    assert_eq!(found.recovering, None);
    assert_eq!(found.sequencer, Some(held.sequencer));
    assert_eq!(found.replicas, held.replicas);
    assert_eq!(found.generation, restored.generation);
    Ok(())
}

#[test]
fn test_forget_drops_a_worker_from_every_ledger() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?.id;
    let nodes = workers(3);
    store.assign_ledgers(now(), &online(&nodes))?;
    let tx = store.connection.write()?;
    forget(&tx, nodes[1], now())?;
    tx.commit()?;
    let forgotten = store.find_ledger(ledger.to_string())?;
    assert!(!forgotten.replicas.contains(&nodes[1]));

    // Forgetting the sequencer's worker leaves the ledger without a route
    // until the next pass, and its replicas hold on to their entries.
    let sequencer = forgotten.sequencer.ok_or("no sequencer")?;
    let tx = store.connection.write()?;
    forget(&tx, sequencer, now())?;
    let keeper = forgotten
        .replicas
        .iter()
        .copied()
        .find(|node| *node != sequencer)
        .ok_or("no other replica")?;
    let kept = ledger_routes(&tx, keeper)?;
    assert_eq!(kept.routes, []);
    assert_eq!(kept.held, [ledger]);

    // Nobody has the entries once the last one is forgotten, so the ledger
    // doesn't start again empty on workers that are there.
    forget(&tx, keeper, now())?;
    tx.commit()?;
    assert_eq!(store.find_ledger("tasks")?.state, State::Lost);
    store.assign_ledgers(now(), &online(&workers(6)[3..]))?;
    assert_eq!(store.find_ledger("tasks")?.replicas, []);
    Ok(())
}

fn bound_spec(name: &str, bindings: Vec<Binding>) -> InstanceSpec {
    InstanceSpec {
        ledgers: bindings,
        ..testing::spec(name)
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
    let keeper = ledger_routes(&tx, assigned.replicas[0])?.routes;
    assert_eq!(keeper.len(), 1);
    assert!(!keeper[0].call_only);
    assert!(keeper[0].settled);
    assert_eq!(keeper[0].clients, vec![client]);
    let caller = ledger_routes(&tx, client)?.routes;
    assert_eq!(caller.len(), 1);
    assert!(caller[0].call_only);
    let stranger = ledger_routes(&tx, NodeId::new())?;
    assert_eq!(stranger.routes, []);
    assert_eq!(stranger.held, []);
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
            damaged: Vec::new(),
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
    let routes = ledger_routes(&tx, client)?.routes;
    assert_eq!(routes[0].holder.map(|holder| holder.writer), Some(holder));
    Ok(())
}

// A drain moves a ledger off the worker and holds the drain until it has.
#[test]
fn test_a_drain_waits_for_the_move() -> Result {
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
