use std::collections::HashMap;

use capsid_database::{Result, records};
use capsid_model::{
    LedgerId, NodeId, ShardId,
    cluster::majority,
    event::Detail,
    execution::HeldShard,
    ledger::{
        LEDGER_GONE_MS, Ledger, REPLICAS, Recovering, Segment, SegmentReason, Shard, ShardSettled,
        ShardState, ShardStopped, State,
    },
    time::UnixMillis,
};
use capsid_placement::replicas::{self, same_set};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, WorkerContact, events,
    ledgers::{
        get, lineage, remove,
        shards::{
            active_shards, count_past, delete_position, get_numbered, get_shard, insert_shard,
            new_shard,
        },
        update_shard,
    },
    reach::{self, Patience, Remains, Workers, list},
};

const SHARD_RECOVERING: &str = "
    SELECT EXISTS(
        SELECT 1 FROM ledger_shards
        WHERE state = 'active' AND json_extract(record, '$.recovering') IS NOT NULL
    )";

// The label that each ledger spreads the replicas of a shard over.
const LIST_SPREADS: &str = "
    SELECT id, json_extract(record, '$.spread') FROM ledgers
    WHERE name IS NOT NULL AND json_extract(record, '$.spread') IS NOT NULL";

// The copies whose source is gone, so that they can't be finished.
const LIST_ORPHANED_FORKS: &str = "
    SELECT f.record FROM ledgers f
    LEFT JOIN ledgers s ON s.id = json_extract(f.record, '$.source') AND s.name IS NOT NULL
    WHERE f.name IS NOT NULL AND json_extract(f.record, '$.source') IS NOT NULL AND s.id IS NULL";

pub(crate) const PATIENCE: Patience = Patience {
    gone_ms: LEDGER_GONE_MS,
    leased: false,
};

// The replicas a shard should have: the live ones it has, the
// sequencer's first, then live workers by spread and load, and silent
// ones until they are gone. A draining one goes even when nothing
// replaces it: two replicas tolerate what three with one leaving do, and
// the drain can end.
fn choose(workers: &Workers, spread: Option<&str>, shard: &Shard) -> Vec<NodeId> {
    let keep: Vec<NodeId> = shard
        .sequencer
        .iter()
        .chain(&shard.replicas)
        .copied()
        .filter(|node| workers.live(*node))
        .collect();
    let mut chosen = replicas::choose(&keep, workers.candidates(), spread, REPLICAS);
    for node in &shard.replicas {
        if chosen.len() < REPLICAS && workers.silent_ms(*node).is_some() && !chosen.contains(node) {
            chosen.push(*node);
        }
    }
    chosen
}

fn why(workers: &Workers, before: &Shard, after: &Shard) -> SegmentReason {
    let draining = |nodes: &[NodeId]| nodes.iter().any(|node| workers.draining(*node));
    match before.sequencer {
        None if before.generation == 0 => SegmentReason::Assign,
        None => SegmentReason::Forget,
        Some(node) if workers.draining(node) => SegmentReason::Drain,
        Some(node) if after.sequencer != Some(node) => SegmentReason::Failover,
        Some(_) if draining(&before.replicas) => SegmentReason::Drain,
        Some(_) => SegmentReason::Replace,
    }
}

// Whether a restored leader knows a shard's newest replicas: no newer ones have
// taken over while a majority of these knows of none.
fn confirmed(shard: &Shard, recovering: &Recovering) -> bool {
    [&shard.replicas, &shard.previous]
        .into_iter()
        .filter(|nodes| !nodes.is_empty())
        .all(|nodes| {
            let known = nodes
                .iter()
                .filter(|node| recovering.confirmed.contains(node));
            known.count() >= majority(nodes.len())
        })
}

// Moves the replicas to `chosen` with the first live one sequencing,
// raising the generation, or says why it can't yet.
fn assign(workers: &Workers, spread: Option<&str>, shard: &mut Shard, now: UnixMillis) {
    if let Some(recovering) = &shard.recovering {
        if !confirmed(shard, recovering) {
            shard.waiting = Some(format!(
                "too few of the workers that kept its entries before the restore ({}) have said whether they still do",
                list(&shard.replicas)
            ));
            return;
        }

        shard.recovering = None;
    }

    let chosen = choose(workers, spread, shard);
    let current = shard.sequencer;
    let Some(sequencer) = current
        .filter(|node| workers.live(*node) && chosen.contains(node))
        .or_else(|| chosen.iter().copied().find(|node| workers.live(*node)))
    else {
        shard.waiting = Some(if shard.replicas.is_empty() {
            "no live worker can keep its entries".to_owned()
        } else {
            format!(
                "none of the workers that keep its entries ({}) is live",
                list(&shard.replicas)
            )
        });
        return;
    };

    let mut ordered = vec![sequencer];
    ordered.extend(chosen.iter().copied().filter(|node| *node != sequencer));
    if current == Some(sequencer) && same_set(&ordered, &shard.replicas) {
        if settled(shard) || shard.stopped.is_some() {
            shard.waiting = None;
        }
        return;
    }

    if let Some(node) = current
        && let Some(ms) = workers.silent_ms(node)
    {
        shard.waiting = Some(format!(
            "its sequencer's worker {node} has been out of contact for {ms} ms; it moves after {LEDGER_GONE_MS} ms"
        ));
        return;
    }

    let holders = if shard.previous.is_empty() {
        &shard.replicas
    } else {
        &shard.previous
    };
    if !workers.quorum(holders) || !workers.quorum(&shard.replicas) {
        shard.waiting = Some(format!(
            "fewer than a majority of the workers that keep its entries ({}) are reachable",
            list(holders)
        ));
        return;
    }

    if shard.previous.is_empty() && shard.generation > 0 && !same_set(&ordered, &shard.replicas) {
        shard.previous.clone_from(&shard.replicas);
    }

    shard.replicas = ordered;
    shard.sequencer = Some(sequencer);
    shard.generation += 1;
    shard.stopped = None;
    shard.moved_at = now;
    shard.waiting = Some("its new sequencer has not yet aligned its replicas".to_owned());
}

// Whether a shard waits for its workers since a restore.
pub(crate) fn recovering(connection: &Connection) -> Result<bool> {
    records::exists(connection, SHARD_RECOVERING, [])
}

// Takes what worker `node` says of the shards it keeps after a restore. Their
// replicas may have moved since the state that the leader has, which may also lack
// shards of ledgers that it knows.
pub(crate) fn confirm(
    connection: &Connection,
    node: NodeId,
    held: &[HeldShard],
    now: UnixMillis,
) -> Result<()> {
    for held in held {
        let Some(mut shard) = known(connection, held, now)? else {
            continue;
        };
        if held.opened && !shard.opened {
            shard.opened = true;
            update_shard(connection, &mut shard, now)?;
        }

        if shard.opened {
            lineage::end_parent(connection, &shard, now)?;
        }

        let Some(recovering) = &mut shard.recovering else {
            continue;
        };
        if held.generation < recovering.generation {
            continue;
        }

        if held.generation > recovering.generation {
            *recovering = Recovering {
                generation: held.generation,
                confirmed: Vec::new(),
            };
            shard.generation = shard.generation.max(held.generation + 1);
            shard.sequencer = held.sequencer;
            shard.replicas.clone_from(&held.replicas);
            shard.previous.clone_from(&held.previous);
        } else if held.previous.is_empty() {
            shard.previous.clear();
        }

        if !recovering.confirmed.contains(&node) {
            recovering.confirmed.push(node);
        }

        update_shard(connection, &mut shard, now)?;
    }
    Ok(())
}

// The active shard that a worker holds, which the leader may first have to add
// to its ledger.
fn known(connection: &Connection, held: &HeldShard, now: UnixMillis) -> Result<Option<Shard>> {
    if let Some(shard) = get_shard(connection, held.id)? {
        return Ok(Some(shard).filter(|shard| shard.state == ShardState::Active));
    }

    let Some(ledger) = get(connection, held.ledger)?.filter(|ledger| ledger.state == State::Active)
    else {
        return Ok(None);
    };
    let follows = held.parent.is_none_or(|parent| parent.shard < held.number);
    if !follows || get_numbered(connection, held.ledger, held.number)?.is_some() {
        return Ok(None);
    }

    let mut shard = Shard {
        id: held.id,
        note: held.note.clone(),
        parent: held.parent,
        opened: lineage::is_named(connection, held.ledger, held.number, held.parent)?,
        recovering: Some(Recovering::default()),
        ..new_shard(&ledger, held.number)
    };
    insert_shard(connection, &mut shard)?;
    count_past(connection, held.ledger, held.number, now)?;
    Ok(Some(shard))
}

// Drops a lost worker from every shard's replicas. One that it was the last to
// keep is lost.
pub(crate) fn forget(connection: &Connection, node: NodeId, now: UnixMillis) -> Result<()> {
    for mut shard in active_shards(connection)? {
        let remains = reach::forget(&mut shard.replicas, &mut shard.previous, node);
        if shard.sequencer == Some(node) {
            shard.sequencer = None;
        }

        if remains == Remains::Nothing {
            shard.state = ShardState::Lost;
            shard.restoring = false;
            shard.sequencer = None;
            shard.replicas.clear();
            shard.stopped = None;
            shard.recovering = None;
            shard.waiting = None;
        }

        // Whoever forgets the worker accepts that its newest entries are gone.
        if matches!(remains, Remains::Few { .. }) {
            delete_position(connection, shard.id)?;
        }

        update_shard(connection, &mut shard, now)?;
        if let Remains::Few { left } = remains {
            events::noted(connection, &shard, Detail::ReplicasForgotten { left }, now)?;
        }
    }
    Ok(())
}

impl ControllerStore {
    // Gives each shard a sequencer and replicas on live workers, and moves them
    // off workers that are gone or draining, each change at a new generation.
    pub fn assign_ledgers(&mut self, now: UnixMillis, contacts: &[WorkerContact]) -> Result<()> {
        let tx = self.connection.write()?;
        for mut fork in records::list::<Ledger>(&tx, LIST_ORPHANED_FORKS, [])? {
            remove(&tx, &mut fork, now)?;
        }

        let spreads: HashMap<LedgerId, String> =
            records::rows(&tx, LIST_SPREADS, [], |row| Ok((row.get(0)?, row.get(1)?)))?
                .into_iter()
                .collect();
        let shards = active_shards(&tx)?;
        let mut workers = Workers::observe(
            &tx,
            contacts,
            PATIENCE,
            shards.iter().flat_map(|shard| shard.replicas.clone()),
        )?;
        for mut shard in shards {
            let before = shard.clone();
            let spread = spreads.get(&shard.ledger).map(String::as_str);
            assign(&workers, spread, &mut shard, now);
            if shard == before {
                continue;
            }

            workers.replace(&before.replicas, &shard.replicas);
            update_shard(&tx, &mut shard, now)?;
            if let Some(to) = shard.sequencer
                && shard.generation != before.generation
            {
                let detail = Detail::SegmentMoved {
                    reason: why(&workers, &before, &shard),
                    from: before.sequencer,
                    to,
                    before: before.generation,
                    generation: shard.generation,
                };
                events::noted(&tx, &shard, detail, now)?;
            }
        }

        tx.commit()
    }

    // Takes word from worker `node` that it sequences these shards at their
    // newest generation: the segment before it ends where the sequencer's
    // claim found the log's end, and the replicas before no longer count.
    pub fn settle_ledgers(
        &mut self,
        node: NodeId,
        settled: &[ShardSettled],
        now: UnixMillis,
    ) -> Result<()> {
        if settled.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for report in settled {
            let Some(mut shard) = sequenced(&tx, node, report.shard, report.generation)? else {
                continue;
            };
            if shard.reopening {
                delete_position(&tx, shard.id)?;
            }

            settle(&mut shard, node, report.end);
            update_shard(&tx, &mut shard, now)?;
        }

        tx.commit()
    }

    // Takes word from worker `node` that its sequencers of these shards don't
    // start, since acknowledged entries are missing.
    pub fn stop_ledgers(
        &mut self,
        node: NodeId,
        stopped: &[ShardStopped],
        now: UnixMillis,
    ) -> Result<()> {
        if stopped.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for report in stopped {
            let Some(mut shard) = sequenced(&tx, node, report.shard, report.generation)?
                .filter(|shard| !settled(shard))
            else {
                continue;
            };
            shard.stopped = Some(report.reason.clone());
            shard.waiting = None;
            update_shard(&tx, &mut shard, now)?;
        }

        tx.commit()
    }
}

// The active shard, if `node` sequences it at `generation` and no newer one.
pub(crate) fn sequenced(
    connection: &Connection,
    node: NodeId,
    id: ShardId,
    generation: u64,
) -> Result<Option<Shard>> {
    Ok(get_shard(connection, id)?.filter(|shard| {
        shard.state == ShardState::Active
            && shard.sequencer == Some(node)
            && shard.generation == generation
    }))
}

// Ends the segments before at `end` and opens the newest generation's. The log
// of a shard that was reopened may end before segments that are closed.
fn settle(shard: &mut Shard, node: NodeId, end: u64) {
    if shard
        .segments
        .last()
        .is_some_and(|segment| segment.generation == shard.generation)
    {
        return;
    }

    shard.segments.retain(|segment| segment.first <= end);
    if let Some(last) = shard.segments.last_mut() {
        last.end = Some(last.end.map_or(end, |old| old.min(end)));
    }

    if shard.reopening {
        shard.reopening = false;
        shard.snapshots.clear();
    }

    shard.segments.push(Segment {
        generation: shard.generation,
        sequencer: node,
        first: end + 1,
        end: None,
    });
    shard.previous.clear();
    shard.stopped = None;
    shard.waiting = None;
}

// Whether the newest generation's sequencer reported its claim.
pub(crate) fn settled(shard: &Shard) -> bool {
    shard
        .segments
        .last()
        .is_some_and(|segment| segment.generation == shard.generation)
}
