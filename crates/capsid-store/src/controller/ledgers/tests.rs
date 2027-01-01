use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

use capsid_core::{Category, testing::Result, units::HOUR_MS};
use capsid_database::records;
use capsid_host::secret::Keyring;
use capsid_model::{
    Instance, InstanceSpec, LedgerId, NodeId, RequestId, ShardId, Valid,
    drain::{Blocker, DrainRequest},
    execution::{HeldShard, Inventory},
    ledger::{
        Access, Claimant, End, LEDGER_GONE_MS, LedgerReport, NewShard, Parent, ReaderPosition,
        ReaderReport, Recovering, ShardRole, ShardSettled, ShardState, ShardStopped, ShardUse,
        SnapshotRef, Writer,
    },
    private_network::ShardRoute,
    time::UnixMillis,
    workload,
};
use capsid_protocol::ContentDigest;

use crate::{
    ControllerStore, WorkerContact,
    controller::ledgers::*,
    testing::{
        self, contact, new_instance, online, silent,
        sleepers::{self, NOW},
        valid_name,
    },
};

fn now() -> UnixMillis {
    UnixMillis::from_ms(1_000)
}

fn workers(count: usize) -> Vec<NodeId> {
    let mut nodes: Vec<NodeId> = (0..count).map(|_| NodeId::new()).collect();
    nodes.sort();
    nodes
}

fn create(store: &mut ControllerStore, name: &str) -> Result<LedgerId> {
    let spec = Valid::create(Spec::new(valid_name(name)))?;
    Ok(store.create_ledger(RequestId::new(), spec, now())?.id)
}

fn settle(store: &mut ControllerStore, ledger: LedgerId, end: u64) -> Result<Shard> {
    let current = store.find_shard(ledger, 0)?;
    let sequencer = current.sequencer.ok_or("no sequencer")?;
    store.settle_ledgers(
        sequencer,
        &[ShardSettled {
            shard: current.id,
            generation: current.generation,
            end,
        }],
        now(),
    )?;
    Ok(store.find_shard(ledger, 0)?)
}

// Where `shard` stands with its last entry at `next - 1` and nobody's claim.
fn stands(shard: &Shard, next: u64) -> ShardUse {
    ShardUse {
        shard: shard.id,
        generation: shard.generation,
        first: 1,
        next,
        epoch: 0,
        holder: None,
        ended: None,
        stored_bytes: 100,
        snapshots: Vec::new(),
        damaged: Vec::new(),
        appends: 3,
        append_bytes: 30,
    }
}

fn report(store: &mut ControllerStore, shard: &Shard, sequence: u64, used: ShardUse) -> Result {
    let report = LedgerReport {
        sequence,
        shards: vec![used],
    };
    let sequencer = shard.sequencer.ok_or("no sequencer")?;
    Ok(store.report_ledgers(sequencer, &report, now())?)
}

fn routes(store: &mut ControllerStore, node: NodeId) -> Result<Vec<ShardRoute>> {
    let tx = store.connection.write()?;
    Ok(ledger_routes(&tx, node)?
        .into_iter()
        .flat_map(|route| route.shards)
        .collect())
}

// Runs the balance as the leader's loop does, and says what `instance` gets of
// the ledger's shards.
fn asks(
    store: &mut ControllerStore,
    instance: &Instance,
    ledger: LedgerId,
    ready: &[u32],
    at: u64,
) -> Result<Vec<ShardRole>> {
    let ready = ready.iter().copied().collect();
    store.assigned_shards(instance, (ledger, None), &ready, at, now())?;
    store.assign_shards(now(), Instant::now(), &online(&[testing::node()]))?;
    let list = store.assigned_shards(instance, (ledger, None), &ready, at, now())?;
    Ok(list.shards.iter().map(|row| row.role).collect())
}

fn claims(store: &mut ControllerStore, shard: &Shard, instance: &Instance, at: u64) -> Result {
    let used = ShardUse {
        epoch: at,
        holder: Some(Claimant {
            index: at,
            writer: Writer::Attempt {
                instance: instance.id,
                attempt: instance.attempt,
            },
            data: None,
        }),
        ..stands(shard, 1)
    };
    report(store, shard, at, used)
}

// The replica that an update starts takes the shards of the one it replaces,
// which serves until then.
#[test]
fn test_an_update_waits_for_the_shards_of_the_old_replica() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    store.assign_ledgers(now(), &online(&workers(1)))?;
    let shard = settle(&mut store, ledger, 0)?;
    let version = |argument: &str| -> Result<workload::Spec> {
        Ok(serde_json::from_value(serde_json::json!({
            "name": "db", "kind": "service", "image": "mutable", "egress": "none",
            "replicas": 1, "argv": [argument],
            "ledgers": [{"name": "tasks", "access": "append", "assign": true}],
        }))?)
    };
    let (_, old) = sleepers::service(&mut store, version("old")?)?;
    assert_eq!(asks(&mut store, &old, ledger, &[], 1)?, [ShardRole::Hold]);
    claims(&mut store, &shard, &old, 1)?;

    let spec = Valid::create(version("new")?)?;
    let workload = store.deploy_workload(RequestId::new(), spec, NOW)?;
    let new = sleepers::candidate(&mut store, &workload)?;
    assert!(!store.takes_shards(old.id, &new, false, NOW)?);
    assert_eq!(asks(&mut store, &new, ledger, &[], 1)?, []);
    assert_eq!(asks(&mut store, &old, ledger, &[], 2)?, [ShardRole::Hold]);

    assert!(!store.takes_shards(old.id, &new, false, NOW)?);
    assert_eq!(asks(&mut store, &new, ledger, &[], 2)?, [ShardRole::Follow]);
    assert_eq!(asks(&mut store, &new, ledger, &[0], 3)?, [ShardRole::Hold]);
    // The old replica writes until the new one claims the shard.
    assert!(!store.takes_shards(old.id, &new, false, NOW)?);
    claims(&mut store, &shard, &new, 2)?;
    assert_eq!(asks(&mut store, &old, ledger, &[], 3)?, []);
    assert!(store.takes_shards(old.id, &new, false, NOW)?);
    Ok(())
}

#[test]
fn test_a_lost_sequencer_moves_after_the_gone_time_and_keeps_previous() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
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
    let held = store.find_shard(ledger, 0)?;
    assert_eq!(held.generation, 1);
    assert!(
        held.waiting
            .is_some_and(|reason| reason.contains("out of contact"))
    );

    contacts.pop();
    contacts.push(silent(sequencer, LEDGER_GONE_MS));
    store.assign_ledgers(now(), &contacts)?;
    let moved = store.find_shard(ledger, 0)?;
    assert_eq!(moved.generation, 2);
    assert_ne!(moved.sequencer, Some(sequencer));
    assert!(!moved.replicas.contains(&sequencer));
    assert_eq!(moved.replicas.len(), 3);
    assert_eq!(moved.previous, first.replicas);

    // A settle for the old generation changes nothing.
    store.settle_ledgers(
        sequencer,
        &[ShardSettled {
            shard: moved.id,
            generation: 1,
            end: 9,
        }],
        now(),
    )?;
    assert_eq!(store.find_shard(ledger, 0)?, moved);

    let settled = settle(&mut store, ledger, 7)?;
    assert_eq!(settled.previous, Vec::<NodeId>::new());
    assert_eq!(settled.segments.len(), 2);
    assert_eq!(settled.segments[0].end, Some(7));
    assert_eq!(settled.segments[1].first, 8);
    assert_eq!(settled.segments[1].generation, 2);
    Ok(())
}

#[test]
fn test_a_shard_waits_without_a_majority_of_its_replicas() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let first = settle(&mut store, ledger, 0)?;
    let mut contacts = vec![contact(nodes[3])];
    for node in &first.replicas[1..] {
        contacts.push(silent(*node, LEDGER_GONE_MS));
    }

    contacts.push(contact(first.replicas[0]));
    store.assign_ledgers(now(), &contacts)?;
    let waiting = store.find_shard(ledger, 0)?;
    assert_eq!(waiting.generation, 1);
    assert!(
        waiting
            .waiting
            .is_some_and(|reason| reason.contains("majority"))
    );
    Ok(())
}

#[test]
fn test_a_shard_that_misses_entries_stays_stopped_until_it_is_reopened() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let first = settle(&mut store, ledger, 0)?;
    let sequencer = first.sequencer.ok_or("no sequencer")?;
    report(&mut store, &first, 1, stands(&first, 8))?;

    // The next sequencer has to find what this one reported.
    let mut contacts = online(&nodes);
    contacts.retain(|contact| contact.node != sequencer);
    contacts.push(silent(sequencer, LEDGER_GONE_MS));
    store.assign_ledgers(now(), &contacts)?;
    let moved = store.find_shard(ledger, 0)?;
    let next = moved.sequencer.ok_or("no sequencer")?;
    let route =
        |store: &mut ControllerStore| -> Result<ShardRoute> { Ok(routes(store, next)?.remove(0)) };
    let asked = route(&mut store)?;
    assert_eq!((asked.reached, asked.reopen), (7, false));

    let stopped = [ShardStopped {
        shard: moved.id,
        generation: moved.generation,
        reason: "entries 6 and 7 are missing".to_owned(),
    }];
    store.stop_ledgers(next, &stopped, now())?;
    store.assign_ledgers(now(), &contacts)?;
    let found = store.find_shard(ledger, 0)?;
    assert_eq!(found.generation, moved.generation);
    assert_eq!(route(&mut store)?.stopped, Some(stopped[0].reason.clone()));

    let reopened = store.reopen_shard(ledger, 0, now())?;
    assert_eq!(reopened.generation, moved.generation + 1);
    assert!(route(&mut store)?.reopen);
    let settled = settle(&mut store, ledger, 5)?;
    assert_eq!((settled.stopped, settled.reopening), (None, false));
    assert_eq!(settled.segments[0].end, Some(5));
    assert_eq!(settled.segments[1].first, 6);
    Ok(())
}

// The replicas moved from the first three workers to the others after the state
// that is restored, and a program split the shard. The first three have nothing
// left, and would start the shard empty.
#[test]
fn test_a_restored_leader_waits_for_the_newest_replicas_and_adopts_new_shards() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let nodes = workers(6);
    store.assign_ledgers(now(), &online(&nodes[..3]))?;
    let known = settle(&mut store, ledger, 0)?;
    let tx = store.connection.write()?;
    let mut restored = Shard {
        generation: known.generation + 1_000,
        recovering: Some(Recovering {
            generation: known.generation,
            confirmed: Vec::new(),
        }),
        ..known.clone()
    };
    update_shard(&tx, &mut restored, now())?;
    tx.commit()?;
    let contacts = online(&nodes);
    let answer = |store: &mut ControllerStore, node: NodeId, held: Vec<HeldShard>| -> Result {
        let inventory = Inventory {
            ledger_shards: held,
            ..Inventory::default()
        };
        assert!(store.worker_unadopted(node, None)?.is_some());
        store.adopt_worker(node, None, &inventory, now())?;
        store.assign_ledgers(now(), &contacts)?;
        Ok(())
    };
    for node in &nodes[..3] {
        answer(&mut store, *node, Vec::new())?;
        let waiting = store.find_shard(ledger, 0)?;
        assert_eq!(waiting.recovering, restored.recovering);
    }

    let held = HeldShard {
        id: known.id,
        ledger,
        number: 0,
        note: None,
        parent: None,
        opened: false,
        generation: known.generation + 2,
        sequencer: Some(nodes[4]),
        replicas: nodes[3..].to_vec(),
        previous: Vec::new(),
    };
    let split = HeldShard {
        id: ShardId::new(),
        number: 4,
        note: Some("m-z".to_owned()),
        parent: Some(Parent { shard: 0, epoch: 9 }),
        generation: 3,
        ..held.clone()
    };
    answer(&mut store, nodes[3], vec![held.clone(), split.clone()])?;
    for number in [0, 4] {
        let one = store.find_shard(ledger, number)?;
        assert!(one.recovering.is_some() && one.waiting.is_some());
    }

    answer(&mut store, nodes[4], vec![held.clone(), split.clone()])?;
    let found = store.find_shard(ledger, 0)?;
    assert_eq!(found.recovering, None);
    assert_eq!(found.sequencer, held.sequencer);
    assert_eq!(found.replicas, held.replicas);
    assert_eq!(found.generation, restored.generation);
    let adopted = store.find_shard(ledger, 4)?;
    assert_eq!(
        (adopted.id, &adopted.note, adopted.parent),
        (split.id, &split.note, split.parent)
    );
    assert_eq!(adopted.replicas, split.replicas);
    assert!(adopted.generation > split.generation);

    // The numbers count on after it.
    let made = store.create_shards(ledger, RequestId::new(), &[NewShard::default()], now())?;
    assert_eq!(made[0].number, 5);
    Ok(())
}

#[test]
fn test_a_shard_that_was_split_goes_once_its_successors_have_snapshots() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let nodes = workers(3);
    let parent = NewShard {
        note: None,
        parent: Some(Parent { shard: 0, epoch: 1 }),
    };
    // The second attempt is the one that ends the shard.
    for new in [vec![parent.clone()], vec![parent.clone(), parent]] {
        store.create_shards(ledger, RequestId::new(), &new, now())?;
    }
    store.assign_ledgers(now(), &online(&nodes))?;
    // The shards that are there, and whether they were opened.
    let there = |store: &ControllerStore| -> Vec<(u32, bool)> {
        let found = (0..4).filter_map(|number| store.find_shard(ledger, number).ok());
        found.map(|shard| (shard.number, shard.opened)).collect()
    };

    let first = store.find_shard(ledger, 0)?;
    let ended = ShardUse {
        epoch: 2,
        ended: Some(End {
            index: 7,
            successors: vec![2, 3],
        }),
        ..stands(&first, 8)
    };
    report(&mut store, &first, 1, ended)?;
    store.remove_unneeded_shards(now())?;
    let split = [(0, false), (2, true), (3, true)];
    assert_eq!(there(&store), split);

    let snapshot = SnapshotRef {
        index: 1,
        size_bytes: 10,
        digest: ContentDigest::of(b"state"),
        epoch: 1,
        holder: None,
        objects: false,
    };
    let later = now().after(HOUR_MS);
    for (sequence, number) in [(2, 2), (3, 3)] {
        store.remove_unneeded_shards(now())?;
        store.remove_unneeded_shards(later)?;
        assert_eq!(there(&store), split);
        let shard = store.find_shard(ledger, number)?;
        let saved = ShardUse {
            snapshots: vec![snapshot.clone()],
            ..stands(&shard, 2)
        };
        report(&mut store, &shard, sequence, saved)?;
    }

    store.remove_unneeded_shards(later)?;
    assert_eq!(there(&store), split);
    store.remove_unneeded_shards(later.after(HOUR_MS))?;
    assert_eq!(there(&store), split[1..]);
    let kept: Vec<u32> = routes(&mut store, nodes[0])?
        .iter()
        .map(|route| route.number)
        .collect();
    assert_eq!(kept, [2, 3]);
    Ok(())
}

// A reader needs a shard that ended until it has read the end, and nothing of the
// shards after it before that.
#[test]
fn test_a_reader_goes_through_a_split_in_order() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let child = NewShard {
        note: None,
        parent: Some(Parent { shard: 0, epoch: 1 }),
    };
    store.create_shards(ledger, RequestId::new(), &[child], now())?;
    store.assign_ledgers(now(), &online(&workers(1)))?;
    let spec = serde_json::from_value(serde_json::json!({
        "name": "search", "kind": "service", "image": "mutable", "egress": "none", "replicas": 1,
        "ledgers": [{"name": "tasks", "access": "read", "reader": "index", "assign": true}],
    }))?;
    let (_, instance) = sleepers::service(&mut store, spec)?;
    let reader = valid_name("index");

    let first = store.find_shard(ledger, 0)?;
    let sequencer = first.sequencer.ok_or("no sequencer")?;
    let ended = ShardUse {
        epoch: 2,
        ended: Some(End {
            index: 7,
            successors: vec![1],
        }),
        ..stands(&first, 8)
    };
    report(&mut store, &first, 1, ended)?;
    let second = store.find_shard(ledger, 1)?;
    let saved = ShardUse {
        snapshots: vec![SnapshotRef {
            index: 1,
            size_bytes: 10,
            digest: ContentDigest::of(b"state"),
            epoch: 1,
            holder: None,
            objects: false,
        }],
        ..stands(&second, 2)
    };
    report(&mut store, &second, 2, saved)?;

    let later = now().after(2 * HOUR_MS);
    for (index, shards) in [(6, vec![0]), (7, vec![1])] {
        let positions = vec![ReaderPosition { shard: 0, index }];
        store.report_reader(ledger, &reader, &ReaderReport { positions })?;
        assert_eq!(store.reader_floor(sequencer, first.id)?, Some(index));

        let asked = (ledger, Some(&reader));
        store.assigned_shards(&instance, asked, &BTreeSet::new(), index, now())?;
        store.assign_shards(now(), Instant::now(), &online(&[testing::node()]))?;
        let list = store.assigned_shards(&instance, asked, &BTreeSet::new(), index, now())?;
        let given: Vec<u32> = list.shards.iter().map(|row| row.shard).collect();
        assert_eq!(given, shards);

        store.remove_unneeded_shards(now())?;
        store.remove_unneeded_shards(later)?;
        assert_eq!(store.find_shard(ledger, 0).is_ok(), index < 7);
    }
    Ok(())
}

#[test]
fn test_forget_drops_a_worker_from_every_shard() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let nodes = workers(3);
    store.assign_ledgers(now(), &online(&nodes))?;
    let tx = store.connection.write()?;
    forget(&tx, nodes[1], now())?;
    tx.commit()?;
    let forgotten = store.find_shard(ledger, 0)?;
    assert!(!forgotten.replicas.contains(&nodes[1]));

    // Forgetting the sequencer's worker leaves the shard without one until the
    // next pass, and its replicas hold on to their entries.
    let sequencer = forgotten.sequencer.ok_or("no sequencer")?;
    let tx = store.connection.write()?;
    forget(&tx, sequencer, now())?;
    tx.commit()?;
    let keeper = forgotten
        .replicas
        .iter()
        .copied()
        .find(|node| *node != sequencer)
        .ok_or("no other replica")?;
    let kept = routes(&mut store, keeper)?;
    assert_eq!((kept[0].id, kept[0].sequencer), (forgotten.id, None));

    // Nobody has the entries once the last one is forgotten, so the shard
    // doesn't start again empty on workers that are there.
    let tx = store.connection.write()?;
    forget(&tx, keeper, now())?;
    tx.commit()?;
    assert_eq!(store.find_shard(ledger, 0)?.state, ShardState::Lost);
    store.assign_ledgers(now(), &online(&workers(6)[3..]))?;
    assert_eq!(store.find_shard(ledger, 0)?.replicas, []);
    Ok(())
}

fn bound_spec(name: &str, bindings: Vec<Binding>) -> InstanceSpec {
    InstanceSpec {
        ledgers: bindings,
        ..testing::spec(name)
    }
}

fn binding(name: &str, access: Access) -> Binding {
    Binding::new(valid_name(name), access)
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
fn test_routes_name_what_a_worker_keeps_and_who_calls() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    let client = testing::node();
    let nodes = workers(3);
    store.assign_ledgers(now(), &online(&nodes))?;
    let assigned = settle(&mut store, ledger, 0)?;
    let instance = store
        .create_instance(new_instance(
            RequestId::new(),
            bound_spec("agent", vec![binding("tasks", Access::Append)]),
        ))?
        .instance;
    assert_eq!(instance.worker, client);
    let holder = Claimant {
        index: 1,
        writer: Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        },
        data: Some("10.0.0.7:7000".to_owned()),
    };
    let used = ShardUse {
        epoch: 1,
        holder: Some(holder.clone()),
        ..stands(&assigned, 4)
    };
    report(&mut store, &assigned, 1, used.clone())?;
    let reported = store.find_shard(ledger, 0)?;
    assert_eq!(store.ledger_status(ledger)?.stored_bytes, 100);
    // Another worker's word, or the same report again, is not taken.
    let stale = ShardUse { epoch: 7, ..used };
    report(&mut store, &assigned, 1, stale.clone())?;
    let stranger = LedgerReport {
        sequence: 1,
        shards: vec![stale],
    };
    store.report_ledgers(assigned.replicas[1], &stranger, now())?;
    assert_eq!(store.find_shard(ledger, 0)?, reported);

    let tx = store.connection.write()?;
    let kept = ledger_routes(&tx, assigned.replicas[0])?;
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].terms.clients, vec![client]);
    assert!(kept[0].shards[0].settled);
    let known = kept[0].shards[0].holder.clone().ok_or("no holder")?;
    assert_eq!((known.writer, known.data), (holder.writer, holder.data));
    assert_eq!(ledger_routes(&tx, client)?, []);
    drop(tx);

    // The caller follows the ledger in place of a route.
    let newest = BTreeMap::from([(ledger, reported.version)]);
    assert_eq!(store.followed_ledgers(client)?, newest);
    assert_eq!(store.followed_ledgers(assigned.replicas[1])?, newest);
    assert_eq!(store.followed_ledgers(NodeId::new())?, BTreeMap::new());
    assert!(store.shards_after(NodeId::new(), ledger, 0).is_err());
    Ok(())
}

// Appends reach the leader with every report, and no worker waits for them.
#[test]
fn test_an_append_wakes_no_worker_and_a_claim_wakes_them() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
    store.assign_ledgers(now(), &online(&workers(3)))?;
    let shard = settle(&mut store, ledger, 0)?;
    let routes = store.commits().routes();
    let version = shard.version;
    let before = *routes.borrow();
    for sequence in 1..=5 {
        let used = stands(&shard, 1 + sequence * 10);
        report(&mut store, &shard, sequence, used)?;
    }
    assert_eq!(*routes.borrow(), before);
    assert_eq!(store.find_shard(ledger, 0)?.version, version);

    let claimed = ShardUse {
        epoch: 1,
        holder: Some(Claimant {
            index: 1,
            writer: Writer::Operator,
            data: None,
        }),
        ..stands(&shard, 52)
    };
    report(&mut store, &shard, 6, claimed)?;
    assert_ne!(*routes.borrow(), before);
    assert!(store.find_shard(ledger, 0)?.version > version);
    Ok(())
}

// A program asks again after a lost answer, and must not split twice.
#[test]
fn test_shards_are_created_once_for_each_request_and_within_the_limit() -> Result {
    let mut store = testing::store()?;
    let spec = Spec {
        shards: Some(2),
        max_shards: Some(4),
        ..Spec::new(valid_name("kv"))
    };
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec)?, now())?
        .id;
    let request = RequestId::new();
    let new = [
        NewShard {
            note: Some("a-m".to_owned()),
            parent: Some(Parent { shard: 1, epoch: 3 }),
        },
        NewShard {
            note: Some("m-z".to_owned()),
            parent: Some(Parent { shard: 1, epoch: 3 }),
        },
    ];
    let nodes = workers(3);
    store.assign_ledgers(now(), &online(&nodes))?;
    let start = store.shards_after(nodes[0], ledger, 0)?;
    assert_eq!(start.shards.len(), 2);
    let made = store.create_shards(ledger, request, &new, now())?;
    assert_eq!(
        made.iter().map(|shard| shard.number).collect::<Vec<_>>(),
        [2, 3]
    );
    assert_eq!(store.create_shards(ledger, request, &new, now())?, made);
    assert!(
        store
            .create_shards(ledger, request, &new[..1], now())
            .is_err()
    );
    assert!(
        store
            .create_shards(ledger, RequestId::new(), &new[..1], now())
            .is_err()
    );

    // A worker gets only what it doesn't have.
    let last = start.shards[1].listed.version;
    let page = store.shards_after(nodes[0], ledger, last)?;
    assert_eq!(
        page.shards.iter().map(|shard| shard.id).collect::<Vec<_>>(),
        made.iter().map(|shard| shard.id).collect::<Vec<_>>()
    );
    Ok(())
}

// A drain moves a shard off the worker and holds the drain until it has.
#[test]
fn test_a_drain_waits_for_the_move() -> Result {
    let mut store = testing::store()?;
    let ledger = create(&mut store, "tasks")?;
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
    let moved = store.find_shard(ledger, 0)?;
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
fn test_a_shard_key_goes_only_to_its_keepers_and_is_sealed_once_a_keyring_exists() -> Result {
    let mut store = testing::store()?;
    let spec = Spec {
        shards: Some(2),
        ..Spec::new(valid_name("tasks"))
    };
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec)?, now())?
        .id;
    let nodes = workers(4);
    store.assign_ledgers(now(), &online(&nodes[..1]))?;
    let (keeper, stranger) = (nodes[0], nodes[1]);
    let shard = store.find_shard(ledger, 0)?.id;
    let other = store.find_shard(ledger, 1)?.id;

    let none = Keyring::default();
    let key = store.ledger_shard_key(&none, keeper, shard)?;
    assert_eq!(
        store.ledger_shard_key(&none, keeper, shard)?.expose(),
        key.expose()
    );
    assert_ne!(
        store.ledger_shard_key(&none, keeper, other)?.expose(),
        key.expose()
    );
    assert!(matches!(
        store.ledger_shard_key(&none, stranger, shard),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));
    // Without a keyring it is kept plain until one exists.
    assert_eq!(store.keyring_status(&none)?.ledger_keys_to_rewrap, 1);

    let unsealed = testing::keyring(&mut store)?;
    store.rewrap_keyring(&unsealed.root()?)?;
    assert_eq!(store.keyring_status(&unsealed)?.ledger_keys_to_rewrap, 0);
    assert_eq!(
        store.ledger_shard_key(&unsealed, keeper, shard)?.expose(),
        key.expose()
    );
    assert!(
        store
            .ledger_shard_key(&Keyring::default(), keeper, shard)
            .is_err()
    );

    store.remove_ledger("tasks", RequestId::new(), now())?;
    assert!(store.ledger_shard_key(&unsealed, keeper, shard).is_err());
    let left: u64 = records::count(&store.connection, "SELECT COUNT(*) FROM ledger_keys", [])?;
    assert_eq!(left, 0);
    Ok(())
}
