use std::collections::BTreeMap;

use capsid_core::units::{KIB, MIB};
use capsid_database::Result;
use capsid_model::{
    DesiredState, LedgerId, NodeId, ObservedKind,
    ledger::{Holder, HolderState, Ledger, Writer},
    profile::Ceiling,
    private_network::LedgerRoute,
};
use rusqlite::Connection;

use crate::{
    controller::{
        instances,
        ledgers::{active, segments::settled, storage_full},
        projects,
    },
    conversion::to_u32,
};
use capsid_database::records;

// The ledgers the sandboxes on a worker bind.
const NODE_BOUND: &str = "
    SELECT DISTINCT json_extract(json_each.value, '$.ledger')
    FROM instances, json_each(instances.record, '$.spec.ledgers')
    WHERE instances.state <> 'removed'
        AND json_extract(instances.record, '$.worker') = ?1
        AND json_extract(json_each.value, '$.ledger') IS NOT NULL";

// The workers whose sandboxes bind a ledger.
const CLIENTS: &str = "
    SELECT DISTINCT json_extract(instances.record, '$.worker')
    FROM instances, json_each(instances.record, '$.spec.ledgers')
    WHERE instances.state <> 'removed'
        AND json_extract(json_each.value, '$.ledger') = ?1
        AND json_extract(instances.record, '$.worker') IS NOT NULL
    ORDER BY 1";

const REMOVED: &str = "
    SELECT id FROM ledgers
    WHERE json_extract(record, '$.state') = 'removed'
    ORDER BY rowid";

// The routes of the ledgers `node` sequences or keeps; marked as only for
// calling, those its sandboxes bind; and the removed ledgers.
pub(crate) fn ledger_routes(
    connection: &Connection,
    node: NodeId,
) -> Result<(Vec<LedgerRoute>, Vec<LedgerId>)> {
    let bound: Vec<LedgerId> = records::values(connection, NODE_BOUND, [node])?;
    let mut routes: BTreeMap<LedgerId, LedgerRoute> = BTreeMap::new();
    for ledger in active(connection)? {
        let keeps = ledger.replicas.contains(&node) || ledger.previous.contains(&node);
        if !keeps && !bound.contains(&ledger.id) {
            continue;
        }

        if let Some(route) = route(connection, &ledger, !keeps)? {
            routes.insert(ledger.id, route);
        }
    }

    let removed = records::values(connection, REMOVED, [])?;
    Ok((routes.into_values().collect(), removed))
}

fn route(connection: &Connection, ledger: &Ledger, call_only: bool) -> Result<Option<LedgerRoute>> {
    let Some(sequencer) = ledger.sequencer else {
        return Ok(None);
    };
    let terms = projects::terms(connection, ledger.project)?;
    let limit = |ceiling| terms.ledger_limit(ceiling);
    Ok(Some(LedgerRoute {
        ledger: ledger.id,
        project: ledger.project,
        generation: ledger.generation,
        sequencer,
        replicas: ledger.replicas.clone(),
        previous: ledger.previous.clone(),
        clients: records::values(connection, CLIENTS, [ledger.id])?,
        max_bytes: ledger.max_bytes(),
        batch_bytes: limit(Ceiling::LedgerBatchKib) * KIB,
        append_rate: to_u32(limit(Ceiling::LedgerAppendRate), "ledger append rate")?,
        snapshot_bytes: limit(Ceiling::LedgerSnapshotMib) * MIB,
        storage_full: storage_full(connection, ledger.project)?,
        holder: holder(connection, ledger)?,
        settled: settled(ledger),
        call_only,
    }))
}

// The holder of the ledger's claim as the sequencer last reported it, and
// whether its attempt still runs.
fn holder(connection: &Connection, ledger: &Ledger) -> Result<Option<Holder>> {
    let Some(writer) = ledger.reported.as_ref().and_then(|reported| reported.holder) else {
        return Ok(None);
    };
    let state = match writer {
        Writer::Operator => HolderState::Running,
        Writer::Attempt { instance, attempt } => match instances::find(connection, instance) {
            Ok(found) if found.attempt == attempt && found.desired == DesiredState::Running => {
                if found.observed.kind() == ObservedKind::Unknown {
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
