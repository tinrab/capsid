use capsid_database::{Result, records};
use capsid_model::{
    NodeId,
    cluster::majority,
    event::Detail,
    execution::HeldLedger,
    ledger::{
        LEDGER_GONE_MS, Ledger, LedgerSettled, LedgerStopped, REPLICAS, Recovering, Segment,
        SegmentReason, State,
    },
    time::UnixMillis,
};
use capsid_placement::replicas::{self, same_set};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, WorkerContact, events,
    ledgers::{active, get, remove, update},
    reach::{self, Patience, Remains, Workers, list},
};

const LEDGER_RECOVERING: &str = "
    SELECT EXISTS(
        SELECT 1 FROM ledgers
        WHERE json_extract(record, '$.state') = 'active'
            AND json_extract(record, '$.recovering') IS NOT NULL
    )";

const PATIENCE: Patience = Patience {
    gone_ms: LEDGER_GONE_MS,
    leased: false,
};

// The replicas a ledger should have: the live ones it has, the
// sequencer's first, then live workers by spread and load, and silent
// ones until they are gone. A draining one goes even when nothing
// replaces it: two replicas tolerate what three with one leaving do, and
// the drain can end.
fn choose(workers: &Workers, ledger: &Ledger) -> Vec<NodeId> {
    let keep: Vec<NodeId> = ledger
        .sequencer
        .iter()
        .chain(&ledger.replicas)
        .copied()
        .filter(|node| workers.live(*node))
        .collect();
    let mut chosen = replicas::choose(
        &keep,
        workers.candidates(),
        ledger.spread.as_deref(),
        REPLICAS,
    );
    for node in &ledger.replicas {
        if chosen.len() < REPLICAS && workers.silent_ms(*node).is_some() && !chosen.contains(node) {
            chosen.push(*node);
        }
    }
    chosen
}

fn why(workers: &Workers, before: &Ledger, after: &Ledger) -> SegmentReason {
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

// Whether a restored leader knows a ledger's newest replicas: no newer ones have
// taken over while a majority of these knows of none.
fn confirmed(ledger: &Ledger, recovering: &Recovering) -> bool {
    [&ledger.replicas, &ledger.previous]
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
fn assign(workers: &Workers, ledger: &mut Ledger, now: UnixMillis) {
    if let Some(recovering) = &ledger.recovering {
        if !confirmed(ledger, recovering) {
            ledger.waiting = Some(format!(
                "too few of the workers that kept its entries before the restore ({}) have said whether they still do",
                list(&ledger.replicas)
            ));
            return;
        }

        ledger.recovering = None;
    }

    let chosen = choose(workers, ledger);
    let current = ledger.sequencer;
    let Some(sequencer) = current
        .filter(|node| workers.live(*node) && chosen.contains(node))
        .or_else(|| chosen.iter().copied().find(|node| workers.live(*node)))
    else {
        ledger.waiting = Some(if ledger.replicas.is_empty() {
            "no live worker can keep its entries".to_owned()
        } else {
            format!(
                "none of the workers that keep its entries ({}) is live",
                list(&ledger.replicas)
            )
        });
        return;
    };

    let mut ordered = vec![sequencer];
    ordered.extend(chosen.iter().copied().filter(|node| *node != sequencer));
    if current == Some(sequencer) && same_set(&ordered, &ledger.replicas) {
        if settled(ledger) || ledger.stopped.is_some() {
            ledger.waiting = None;
        }
        return;
    }

    if let Some(node) = current
        && let Some(ms) = workers.silent_ms(node)
    {
        ledger.waiting = Some(format!(
            "its sequencer's worker {node} has been out of contact for {ms} ms; it moves after {LEDGER_GONE_MS} ms"
        ));
        return;
    }

    let holders = if ledger.previous.is_empty() {
        &ledger.replicas
    } else {
        &ledger.previous
    };
    if !workers.quorum(holders) || !workers.quorum(&ledger.replicas) {
        ledger.waiting = Some(format!(
            "fewer than a majority of the workers that keep its entries ({}) are reachable",
            list(holders)
        ));
        return;
    }

    if ledger.previous.is_empty() && ledger.generation > 0 && !same_set(&ordered, &ledger.replicas)
    {
        ledger.previous.clone_from(&ledger.replicas);
    }

    ledger.replicas = ordered;
    ledger.sequencer = Some(sequencer);
    ledger.generation += 1;
    ledger.stopped = None;
    ledger.moved_at = now;
    ledger.waiting = Some("its new sequencer has not yet aligned its replicas".to_owned());
}

// Whether a ledger waits for its workers since a restore.
pub(crate) fn recovering(connection: &Connection) -> Result<bool> {
    records::exists(connection, LEDGER_RECOVERING, [])
}

// Takes what worker `node` says of the ledgers it keeps after a restore. Their
// replicas may have moved since the state that the leader has.
pub(crate) fn confirm(
    connection: &Connection,
    node: NodeId,
    held: &[HeldLedger],
    now: UnixMillis,
) -> Result<()> {
    for held in held {
        let Some(mut ledger) =
            get(connection, held.ledger)?.filter(|ledger| ledger.state == State::Active)
        else {
            continue;
        };
        let Some(recovering) = &mut ledger.recovering else {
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
            ledger.sequencer = Some(held.sequencer);
            ledger.replicas.clone_from(&held.replicas);
            ledger.previous.clone_from(&held.previous);
        } else if held.previous.is_empty() {
            ledger.previous.clear();
        }

        if !recovering.confirmed.contains(&node) {
            recovering.confirmed.push(node);
        }

        update(connection, &ledger, now)?;
    }
    Ok(())
}

// Drops a lost worker from every ledger's replicas. A ledger that it was the
// last to keep is lost.
pub(crate) fn forget(connection: &Connection, node: NodeId, now: UnixMillis) -> Result<()> {
    for mut ledger in active(connection)? {
        let remains = reach::forget(&mut ledger.replicas, &mut ledger.previous, node);
        if ledger.sequencer == Some(node) {
            ledger.sequencer = None;
        }

        if remains == Remains::Nothing {
            ledger.state = State::Lost;
            ledger.restoring = false;
            ledger.sequencer = None;
            ledger.replicas.clear();
            ledger.stopped = None;
            ledger.recovering = None;
            ledger.waiting = None;
        }

        // Whoever forgets the worker accepts that its newest entries are gone.
        if matches!(remains, Remains::Few { .. }) {
            ledger.reported = None;
        }

        update(connection, &ledger, now)?;
        if let Remains::Few { left } = remains {
            events::noted(connection, &ledger, Detail::ReplicasForgotten { left }, now)?;
        }
    }
    Ok(())
}

impl ControllerStore {
    // Gives each ledger a sequencer and replicas on live workers, and moves
    // them off workers that are gone or draining, each change at a new
    // generation.
    pub fn assign_ledgers(&mut self, now: UnixMillis, contacts: &[WorkerContact]) -> Result<()> {
        let tx = self.connection.write()?;
        let ledgers = active(&tx)?;
        let mut workers = Workers::observe(
            &tx,
            contacts,
            PATIENCE,
            ledgers.iter().flat_map(|ledger| ledger.replicas.clone()),
        )?;
        for mut ledger in ledgers {
            if let Some(fork) = ledger.fork
                && get(&tx, fork.source)?.is_none_or(|source| source.state != State::Active)
            {
                remove(&tx, &mut ledger, now)?;
                continue;
            }

            let before = ledger.clone();
            assign(&workers, &mut ledger, now);
            if ledger != before {
                workers.replace(&before.replicas, &ledger.replicas);
                update(&tx, &ledger, now)?;
                if let Some(to) = ledger.sequencer
                    && ledger.generation != before.generation
                {
                    let detail = Detail::SegmentMoved {
                        reason: why(&workers, &before, &ledger),
                        from: before.sequencer,
                        to,
                        before: before.generation,
                        generation: ledger.generation,
                    };
                    events::noted(&tx, &ledger, detail, now)?;
                }
            }
        }

        tx.commit()
    }

    // Takes word from worker `node` that it sequences these ledgers at their
    // newest generation: the segment before it ends where the sequencer's
    // claim found the log's end, and the replicas before no longer count.
    pub fn settle_ledgers(
        &mut self,
        node: NodeId,
        settled: &[LedgerSettled],
        now: UnixMillis,
    ) -> Result<()> {
        if settled.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for report in settled {
            let Some(mut ledger) = get(&tx, report.ledger)? else {
                continue;
            };
            if ledger.generation != report.generation || ledger.sequencer != Some(node) {
                continue;
            }

            settle(&mut ledger, node, report.end);
            update(&tx, &ledger, now)?;
        }

        tx.commit()
    }

    // Takes word from worker `node` that its sequencers of these ledgers don't
    // start, since acknowledged entries are missing.
    pub fn stop_ledgers(
        &mut self,
        node: NodeId,
        stopped: &[LedgerStopped],
        now: UnixMillis,
    ) -> Result<()> {
        if stopped.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for report in stopped {
            let Some(mut ledger) = get(&tx, report.ledger)? else {
                continue;
            };
            let current = ledger.generation == report.generation && ledger.sequencer == Some(node);
            if current && !settled(&ledger) {
                ledger.stopped = Some(report.reason.clone());
                ledger.waiting = None;
                update(&tx, &ledger, now)?;
            }
        }

        tx.commit()
    }
}

// Ends the segments before at `end` and opens the newest generation's. The log
// of a ledger that was reopened may end before segments that are closed.
fn settle(ledger: &mut Ledger, node: NodeId, end: u64) {
    if ledger
        .segments
        .last()
        .is_some_and(|segment| segment.generation == ledger.generation)
    {
        return;
    }

    ledger.segments.retain(|segment| segment.first <= end);
    if let Some(last) = ledger.segments.last_mut() {
        last.end = Some(last.end.map_or(end, |old| old.min(end)));
    }

    if ledger.reopening {
        ledger.reopening = false;
        ledger.reported = None;
        ledger.snapshots.clear();
    }

    ledger.segments.push(Segment {
        generation: ledger.generation,
        sequencer: node,
        first: end + 1,
        end: None,
    });
    ledger.previous.clear();
    ledger.stopped = None;
    ledger.waiting = None;
}

// Whether the newest generation's sequencer reported its claim.
pub(crate) fn settled(ledger: &Ledger) -> bool {
    ledger
        .segments
        .last()
        .is_some_and(|segment| segment.generation == ledger.generation)
}
