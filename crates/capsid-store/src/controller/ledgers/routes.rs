use capsid_core::units::{KIB, MIB};
use capsid_database::{Result, records};
use capsid_model::{
    DesiredState, LedgerId, NodeId, ObservedStateKind,
    ledger::{Holder, HolderState, Ledger, State, Writer},
    private_network::LedgerRoute,
    profile::{Ceiling, Terms},
    project::{Limit, Overrun},
    usage::{Meter, hour_of},
};
use rusqlite::Connection;

use crate::{
    controller::{
        faults, instances,
        ledgers::{active, get, segments::settled, stored_mib},
        metering::{self, prices},
        projects::{self, quota},
    },
    conversion::to_u32,
};

// The ledgers the sandboxes on a worker bind, and those its project's
// scripts bind for a script host there.
const LIST_LEDGERS_BOUND_ON_WORKER: &str = "
    SELECT json_extract(json_each.value, '$.ledger')
    FROM instances, json_each(instances.record, '$.spec.ledgers')
    WHERE instances.state <> 'removed'
        AND json_extract(instances.record, '$.worker') = ?1
        AND json_extract(json_each.value, '$.ledger') IS NOT NULL
    UNION
    SELECT json_extract(json_each.value, '$.ledger')
    FROM instances
    JOIN scripts s ON s.project = instances.project AND s.state <> 'removed'
    JOIN script_versions v ON v.script = s.id,
    json_each(v.record, '$.spec.ledgers')
    WHERE instances.state <> 'removed'
        AND json_extract(instances.record, '$.script_host') = 1
        AND json_extract(instances.record, '$.worker') = ?1
        AND json_extract(json_each.value, '$.ledger') IS NOT NULL";

// The workers whose sandboxes, or whose script hosts' scripts, bind a ledger.
const LIST_WORKERS_BINDING_LEDGER: &str = "
    SELECT json_extract(instances.record, '$.worker')
    FROM instances, json_each(instances.record, '$.spec.ledgers')
    WHERE instances.state <> 'removed'
        AND json_extract(json_each.value, '$.ledger') = ?1
        AND json_extract(instances.record, '$.worker') IS NOT NULL
    UNION
    SELECT json_extract(instances.record, '$.worker')
    FROM instances
    JOIN scripts s ON s.project = instances.project AND s.state <> 'removed'
    JOIN script_versions v ON v.script = s.id,
    json_each(v.record, '$.spec.ledgers')
    WHERE instances.state <> 'removed'
        AND json_extract(instances.record, '$.script_host') = 1
        AND json_extract(json_each.value, '$.ledger') = ?1
        AND json_extract(instances.record, '$.worker') IS NOT NULL
    ORDER BY 1";

// What a worker learns of ledgers.
#[derive(Default)]
pub(crate) struct NodeLedgers {
    // Those it sequences or keeps; marked as only for calling, those its
    // sandboxes bind.
    pub(crate) routes: Vec<LedgerRoute>,

    // Those it keeps that have no sequencer, and so no route.
    pub(crate) held: Vec<LedgerId>,

    // Those its sandboxes bind that are lost.
    pub(crate) lost: Vec<LedgerId>,
}

pub(crate) fn ledger_routes(connection: &Connection, node: NodeId) -> Result<NodeLedgers> {
    let bound: Vec<LedgerId> = records::values(connection, LIST_LEDGERS_BOUND_ON_WORKER, [node])?;
    let mut ledgers = NodeLedgers::default();
    for ledger in active(connection)? {
        let keeps = ledger.keeps(node);
        match ledger.sequencer {
            Some(sequencer) if keeps || bound.contains(&ledger.id) => {
                ledgers
                    .routes
                    .push(route(connection, &ledger, sequencer, !keeps)?);
            }
            None if keeps => ledgers.held.push(ledger.id),
            _ => {}
        }
    }

    for id in bound {
        if get(connection, id)?.is_some_and(|ledger| ledger.state == State::Lost) {
            ledgers.lost.push(id);
        }
    }
    Ok(ledgers)
}

fn route(
    connection: &Connection,
    ledger: &Ledger,
    sequencer: NodeId,
    call_only: bool,
) -> Result<LedgerRoute> {
    let terms = projects::terms(connection, ledger.project)?;
    let limit = |ceiling| terms.ledger_limit(ceiling);
    let spent = spent(connection, &terms)?;
    let settled = settled(ledger);
    let reached = ledger
        .reported
        .as_ref()
        .filter(|_| !settled)
        .map_or(0, |reported| reported.next - 1);
    Ok(LedgerRoute {
        ledger: ledger.id,
        project: ledger.project,
        // The replicas are still those of the generation before, so a worker
        // that is asked again after another restore says so.
        generation: ledger
            .recovering
            .as_ref()
            .map_or(ledger.generation, |recovering| recovering.generation),
        sequencer,
        replicas: ledger.replicas.clone(),
        previous: ledger.previous.clone(),
        clients: records::values(connection, LIST_WORKERS_BINDING_LEDGER, [ledger.id])?,
        max_bytes: ledger.max_bytes(),
        entry_bytes: limit(Ceiling::LedgerEntryKib) * KIB,
        append_rate: to_u32(limit(Ceiling::LedgerAppendRate), "ledger append rate")?,
        snapshot_bytes: limit(Ceiling::LedgerSnapshotMib) * MIB,
        keep_snapshots: ledger.keep_snapshots,
        storage_full: quota::storage_full(
            connection,
            ledger.project,
            Limit::LedgerMib,
            stored_mib,
        )?,
        spent,
        holder: holder(connection, ledger)?,
        settled,
        stopped: ledger.stopped.clone(),
        reached,
        reopen: ledger.reopening,
        call_only,
        copying: ledger.fork.is_some() || ledger.restoring,
        faults: faults::replica_faults(connection, ledger.id)?,
    })
}

// Why a budget that the ledger's appends draw on was used up at the last
// usage sample, if one was. A budget counts at the prices of the project that
// has it, and `cost` counts only where a ledger meter has a price.
fn spent(connection: &Connection, terms: &Terms) -> Result<Option<String>> {
    let Some(at) = metering::sampled_at(connection)? else {
        return Ok(None);
    };
    let mut priced = Vec::new();
    for level in &terms.levels {
        let prices = prices::list(connection, Some(level.project))?;
        priced.push(
            [
                Meter::LedgerMibSeconds,
                Meter::LedgerAppendMib,
                Meter::LedgerAppends,
            ]
            .into_iter()
            .any(|meter| {
                prices
                    .price(&meter.into(), hour_of(at))
                    .is_some_and(|price| price.parts() > 0)
            }),
        );
    }

    let spent = quota::spent(connection, terms, Overrun::Refuse, |level, measure| {
        measure.drawn_by_ledgers(priced[level])
    })?;
    Ok(spent.map(|spent| spent.reason))
}

// The holder of the ledger's claim as the sequencer last reported it, and
// whether its attempt still runs.
fn holder(connection: &Connection, ledger: &Ledger) -> Result<Option<Holder>> {
    let Some(writer) = ledger
        .reported
        .as_ref()
        .and_then(|reported| reported.holder)
    else {
        return Ok(None);
    };
    let state = match writer {
        Writer::Operator => HolderState::Running,
        Writer::Attempt { instance, attempt } => match instances::find(connection, instance) {
            Ok(found) if found.attempt == attempt && found.desired == DesiredState::Running => {
                if found.observed.kind() == ObservedStateKind::Unknown {
                    HolderState::Unknown
                } else {
                    HolderState::Running
                }
            }
            Ok(_) => HolderState::Stopped,
            Err(error) if error.is_not_found() => HolderState::Stopped,
            Err(error) => return Err(error),
        },
    };
    Ok(Some(Holder { writer, state }))
}
