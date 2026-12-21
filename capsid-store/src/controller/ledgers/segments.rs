use std::collections::BTreeMap;

use capsid_database::Result;
use capsid_model::{
    NodeId,
    event::Detail,
    ledger::{LEDGER_GONE_MS, Ledger, LedgerSettled, REPLICAS, Segment, SegmentReason},
    time::UnixMillis,
};
use capsid_placement::replicas::{self, Candidate, majority, same_set};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, WorkerContact, drain, events, failure,
    ledgers::{active, load, save},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach {
    // Online, enrolled, and not draining: it may take replicas.
    Live,

    // Online, but emptying; its replicas move elsewhere.
    Draining,

    // Out of contact for this long, or lost.
    Silent(u64),
}

impl Reach {
    fn reachable(self) -> bool {
        matches!(self, Self::Live | Self::Draining)
    }

    fn gone(self) -> bool {
        matches!(self, Self::Silent(ms) if ms >= LEDGER_GONE_MS)
    }
}

// The workers as the leader sees them in this pass, with their labels and
// how many ledger replicas each keeps.
struct Workers {
    reach: BTreeMap<NodeId, Reach>,

    candidates: Vec<Candidate>,
}

impl Workers {
    fn observe(connection: &Connection, contacts: &[WorkerContact]) -> Result<Self> {
        let mut load: BTreeMap<NodeId, usize> = BTreeMap::new();
        for ledger in active(connection)? {
            for node in ledger.replicas {
                *load.entry(node).or_default() += 1;
            }
        }

        let mut reach = BTreeMap::new();
        let mut candidates = Vec::new();
        for contact in contacts {
            let state = if failure::lost(connection, contact.node)? {
                Reach::Silent(u64::MAX)
            } else if !contact.online || contact.silent_ms >= LEDGER_GONE_MS {
                Reach::Silent(contact.silent_ms)
            } else if !contact.ingress || drain::draining(connection, contact.node)?.is_some() {
                Reach::Draining
            } else {
                Reach::Live
            };
            reach.insert(contact.node, state);
            if state == Reach::Live {
                candidates.push(Candidate {
                    node: contact.node,
                    load: load.get(&contact.node).copied().unwrap_or_default(),
                    labels: contact.labels.clone(),
                });
            }
        }
        Ok(Self { reach, candidates })
    }

    // A worker the leader has no report of counts as just gone silent.
    fn reach(&self, node: NodeId) -> Reach {
        self.reach.get(&node).copied().unwrap_or(Reach::Silent(0))
    }

    // Whether a majority of `replicas` answer the leader, or there are none.
    fn quorum(&self, replicas: &[NodeId]) -> bool {
        let reachable = replicas
            .iter()
            .filter(|node| self.reach(**node).reachable())
            .count();
        replicas.is_empty() || reachable >= majority(replicas.len())
    }

    // Silent, but not yet for long enough to be replaced.
    fn within_grace(&self, node: NodeId) -> bool {
        let reach = self.reach(node);
        !reach.reachable() && !reach.gone()
    }

    // The replicas a ledger should have: the live ones it has, the
    // sequencer's first, then live workers by spread and load, and silent
    // ones until they are gone. A draining one goes even when nothing
    // replaces it: two replicas tolerate what three with one leaving do, and
    // the drain can end.
    fn choose(&self, ledger: &Ledger) -> Vec<NodeId> {
        let keep: Vec<NodeId> = ledger
            .sequencer
            .iter()
            .chain(&ledger.replicas)
            .copied()
            .filter(|node| matches!(self.reach(*node), Reach::Live))
            .collect();
        let mut chosen =
            replicas::choose(&keep, &self.candidates, ledger.spread.as_deref(), REPLICAS);
        for node in &ledger.replicas {
            if chosen.len() < REPLICAS && self.within_grace(*node) && !chosen.contains(node) {
                chosen.push(*node);
            }
        }
        chosen
    }

    fn why(&self, before: &Ledger, after: &Ledger) -> SegmentReason {
        let draining = |nodes: &[NodeId]| {
            nodes
                .iter()
                .any(|node| self.reach(*node) == Reach::Draining)
        };
        match before.sequencer {
            None if before.generation == 0 => SegmentReason::Assign,
            None => SegmentReason::Forget,
            Some(node) if self.reach(node) == Reach::Draining => SegmentReason::Drain,
            Some(node) if after.sequencer != Some(node) => SegmentReason::Failover,
            Some(_) if draining(&before.replicas) => SegmentReason::Drain,
            Some(_) => SegmentReason::Replace,
        }
    }

    // Moves the replicas to `chosen` with the first live one sequencing,
    // raising the generation, or says why it can't yet.
    fn assign(&self, ledger: &mut Ledger, now: UnixMillis) {
        let chosen = self.choose(ledger);
        let current = ledger.sequencer;
        let live = |node: &NodeId| self.reach(*node) == Reach::Live;
        let Some(sequencer) = current
            .filter(|node| live(node) && chosen.contains(node))
            .or_else(|| chosen.iter().copied().find(|node| live(node)))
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
            if settled(ledger) {
                ledger.waiting = None;
            }
            return;
        }

        if let Some(node) = current
            && let Reach::Silent(ms) = self.reach(node)
            && !self.reach(node).gone()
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
        if !self.quorum(holders) || !self.quorum(&ledger.replicas) {
            ledger.waiting = Some(format!(
                "fewer than a majority of the workers that keep its entries ({}) are reachable",
                list(holders)
            ));
            return;
        }

        if ledger.previous.is_empty()
            && ledger.generation > 0
            && !same_set(&ordered, &ledger.replicas)
        {
            ledger.previous.clone_from(&ledger.replicas);
        }

        ledger.replicas = ordered;
        ledger.sequencer = Some(sequencer);
        ledger.generation += 1;
        ledger.moved_at = now;
        ledger.waiting = Some("its new sequencer has not yet aligned its replicas".to_owned());
    }
}

fn list(nodes: &[NodeId]) -> String {
    nodes
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

// Drops a lost worker from every ledger's replicas.
pub(crate) fn forget(connection: &Connection, node: NodeId) -> Result<()> {
    for mut ledger in active(connection)? {
        let before = ledger.clone();
        ledger.replicas.retain(|replica| *replica != node);
        ledger.previous.retain(|replica| *replica != node);
        if ledger.sequencer == Some(node) {
            ledger.sequencer = None;
        }

        if ledger != before {
            save(connection, &ledger)?;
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
        let mut workers = Workers::observe(&tx, contacts)?;
        for mut ledger in active(&tx)? {
            let before = ledger.clone();
            workers.assign(&mut ledger, now);
            if ledger != before {
                for node in &before.replicas {
                    if let Some(candidate) = workers.candidates.iter_mut().find(|c| c.node == *node)
                    {
                        candidate.load = candidate.load.saturating_sub(1);
                    }
                }

                for node in &ledger.replicas {
                    if let Some(candidate) = workers.candidates.iter_mut().find(|c| c.node == *node)
                    {
                        candidate.load += 1;
                    }
                }

                save(&tx, &ledger)?;
                if let Some(to) = ledger.sequencer
                    && ledger.generation != before.generation
                {
                    let detail = Detail::SegmentMoved {
                        reason: workers.why(&before, &ledger),
                        from: before.sequencer,
                        to,
                        before: before.generation,
                        generation: ledger.generation,
                    };
                    events::ledger_moved(&tx, &ledger, detail, now)?;
                }
            }
        }

        tx.commit()?;
        Ok(())
    }

    // Takes word from worker `node` that it sequences these ledgers at their
    // newest generation: the segment before it ends where the sequencer's
    // claim found the log's end, and the replicas before no longer count.
    pub fn settle_ledgers(&mut self, node: NodeId, settled: &[LedgerSettled]) -> Result<()> {
        if settled.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for report in settled {
            let Ok(mut ledger) = load(&tx, report.ledger) else {
                continue;
            };
            if ledger.generation != report.generation || ledger.sequencer != Some(node) {
                continue;
            }

            let before = ledger.clone();
            settle(&mut ledger, node, report.end);
            if ledger != before {
                save(&tx, &ledger)?;
            }
        }

        tx.commit()?;
        Ok(())
    }
}

// Closes the open segment at `end` and opens the newest generation's.
fn settle(ledger: &mut Ledger, node: NodeId, end: u64) {
    if ledger
        .segments
        .last()
        .is_some_and(|segment| segment.generation == ledger.generation)
    {
        return;
    }

    if let Some(open) = ledger.segments.last_mut()
        && open.end.is_none()
    {
        open.end = Some(end);
        if open.first > end {
            ledger.segments.pop();
        }
    }

    ledger.segments.push(Segment {
        generation: ledger.generation,
        sequencer: node,
        first: end + 1,
        end: None,
    });
    ledger.previous.clear();
    ledger.waiting = None;
}

// Whether the newest generation's sequencer reported its claim.
pub(crate) fn settled(ledger: &Ledger) -> bool {
    ledger
        .segments
        .last()
        .is_some_and(|segment| segment.generation == ledger.generation)
}
