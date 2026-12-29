use std::collections::BTreeMap;

use capsid_database::{Result, records};
use capsid_model::{
    AttemptId, Instance, InstanceId, NodeId,
    project::Limit,
    time::UnixMillis,
    usage::{Item, Meter, RETENTION_MS, Span},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use super::ledger::{Ledger, Owner};
use crate::controller::projects::quota;

const INTERVAL_BY_ATTEMPT: &str = "SELECT record FROM usage_intervals WHERE attempt = ?1";

const PUT_INTERVAL: &str = "
    INSERT INTO usage_intervals (attempt, node, closed, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(attempt) DO UPDATE SET closed = excluded.closed, record = excluded.record";

const LIST_OPEN_INTERVALS: &str = "SELECT record FROM usage_intervals WHERE closed = 0";

const IS_CLOSED: &str =
    "SELECT EXISTS(SELECT 1 FROM usage_intervals WHERE attempt = ?1 AND closed = 1)";

// A closed interval stays while its attempt is the instance's current one, since
// the worker may report its end again.
const DELETE_SUPERSEDED_INTERVALS: &str = "
    DELETE FROM usage_intervals WHERE attempt NOT IN
        (SELECT json_extract(record, '$.attempt') FROM instances)";

const CLOSE_INTERVALS_OF_WORKER: &str = "UPDATE usage_intervals SET closed = 1 WHERE node = ?1";

const CLOSE_INTERVAL_OF_ATTEMPT: &str = "UPDATE usage_intervals SET closed = 1 WHERE attempt = ?1";

// What one attempt holds of its worker, and up to when the buckets have it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Interval {
    attempt: AttemptId,

    instance: InstanceId,

    node: NodeId,

    owner: Owner,

    held: BTreeMap<Item, u64>,

    billed_to: UnixMillis,
}

impl Interval {
    fn create(connection: &Connection, instance: &Instance, from: UnixMillis) -> Result<Self> {
        let running = quota::running(&instance.spec);
        let gpus = Item {
            meter: Meter::GpuSeconds,
            gpu: instance.gpu_kind.clone(),
        };
        let held = [
            (Meter::InstanceSeconds.into(), 1),
            (Meter::VcpuSeconds.into(), running.get(Limit::Vcpus)),
            (
                Meter::MemoryMibSeconds.into(),
                running.get(Limit::MemoryMib),
            ),
            (gpus, running.get(Limit::Gpus)),
        ];
        Ok(Self {
            attempt: instance.attempt,
            instance: instance.id,
            node: instance.worker,
            owner: Owner::of(connection, instance)?,
            held: held.into_iter().filter(|(_, units)| *units > 0).collect(),
            billed_to: from,
        })
    }

    fn advance(&mut self, ledger: &mut Ledger, to: UnixMillis) -> Result<bool> {
        if to <= self.billed_to {
            return Ok(false);
        }

        // Nobody reads further back than the buckets go.
        let from = self.billed_to.max(to.before(RETENTION_MS));
        for (item, units) in &self.held {
            ledger.add_span(&self.owner, item, *units, (from, to))?;
        }

        self.billed_to = to;
        Ok(true)
    }

    fn put(&self, connection: &Connection, closed: bool) -> Result<()> {
        records::execute(
            connection,
            PUT_INTERVAL,
            params![self.attempt, self.node, closed, records::encode(self)?],
        )?;
        Ok(())
    }
}

// Records what a worker says about the instance's current attempt. The caller
// commits it together with the worker's report, so a report that arrives again
// adds nothing.
pub(crate) fn observe(connection: &Connection, instance: &Instance, span: Span) -> Result<()> {
    if records::exists(connection, IS_CLOSED, [instance.attempt])? {
        return Ok(());
    }

    // Children draw from their parent's budget, which the parent is metered for.
    let known: Option<Interval> =
        records::get(connection, INTERVAL_BY_ATTEMPT, [instance.attempt])?;
    let new = known.is_none();
    let mut interval = match known {
        Some(interval) => interval,
        None if quota::is_child_instance(connection, instance.id)? => return Ok(()),
        None => Interval::create(connection, instance, span.from)?,
    };
    if let Some(to) = span.to {
        let mut ledger = Ledger::open(connection)?;
        interval.advance(&mut ledger, to)?;
        ledger.write(connection)?;
        return interval.put(connection, true);
    }

    if new {
        interval.put(connection, false)?;
    }
    Ok(())
}

// Moves each open interval forward to what its worker last vouched for, by the
// worker's own clock.
pub(crate) fn advance(
    connection: &Connection,
    ledger: &mut Ledger,
    settled: &BTreeMap<NodeId, UnixMillis>,
) -> Result<()> {
    records::execute(connection, DELETE_SUPERSEDED_INTERVALS, [])?;
    for mut interval in records::list::<Interval>(connection, LIST_OPEN_INTERVALS, [])? {
        if let Some(to) = settled.get(&interval.node)
            && interval.advance(ledger, *to)?
        {
            interval.put(connection, false)?;
        }
    }
    Ok(())
}

// A forgotten worker reports nothing more; what it vouched for stays billed.
pub(crate) fn forget_worker(connection: &Connection, node: NodeId) -> Result<()> {
    records::execute(connection, CLOSE_INTERVALS_OF_WORKER, [node])?;
    Ok(())
}

// The same for an attempt that its worker no longer has.
pub(crate) fn forget_attempt(connection: &Connection, attempt: AttemptId) -> Result<()> {
    records::execute(connection, CLOSE_INTERVAL_OF_ATTEMPT, [attempt])?;
    Ok(())
}
