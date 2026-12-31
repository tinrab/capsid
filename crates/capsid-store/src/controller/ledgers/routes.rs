use std::collections::BTreeMap;

use capsid_core::units::{KIB, MIB};
use capsid_database::{Result, records};
use capsid_model::{
    DesiredState, LedgerId, NodeId, ObservedStateKind,
    ledger::{Claimant, Holder, HolderState, Ledger, Shard, Writer},
    private_network::{LedgerRoute, LedgerTerms, ShardRoute},
    profile::{Ceiling, Terms},
    project::{Limit, Overrun},
    usage::{Meter, hour_of},
};
use rusqlite::Connection;

use crate::{
    controller::{
        faults, instances,
        ledgers::{
            get, readers,
            segments::settled,
            shards::{active_shards, position},
            stored_mib,
        },
        metering::{self, prices},
        projects::{self, quota},
    },
    conversion::to_u32,
};

// Each ledger that a sandbox binds, or one of a project's scripts that has a
// script host, with the workers where these run.
const LIST_BOUND: &str = "
    SELECT json_extract(bound.value, '$.ledger'), json_extract(i.record, '$.worker')
    FROM instances i, json_each(i.record, '$.spec.ledgers') bound
    WHERE i.state <> 'removed'
        AND json_extract(bound.value, '$.ledger') IS NOT NULL
        AND json_extract(i.record, '$.worker') IS NOT NULL
    UNION
    SELECT json_extract(bound.value, '$.ledger'), json_extract(i.record, '$.worker')
    FROM instances i
    JOIN scripts s ON s.project = i.project AND s.state <> 'removed'
    JOIN script_versions v ON v.script = s.id,
    json_each(v.record, '$.spec.ledgers') bound
    WHERE i.state <> 'removed'
        AND json_extract(i.record, '$.script_host') = 1
        AND json_extract(bound.value, '$.ledger') IS NOT NULL
        AND json_extract(i.record, '$.worker') IS NOT NULL
    ORDER BY 1, 2";

// The workers with a sandbox that calls each ledger.
pub(crate) fn callers(connection: &Connection) -> Result<BTreeMap<LedgerId, Vec<NodeId>>> {
    let mut callers: BTreeMap<LedgerId, Vec<NodeId>> = BTreeMap::new();
    let bound: Vec<(LedgerId, NodeId)> = records::rows(connection, LIST_BOUND, [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    for (ledger, node) in bound {
        callers.entry(ledger).or_default().push(node);
    }
    Ok(callers)
}

// The shards of ledgers that a worker keeps.
pub(crate) fn ledger_routes(connection: &Connection, node: NodeId) -> Result<Vec<LedgerRoute>> {
    let mut kept: BTreeMap<LedgerId, Vec<Shard>> = BTreeMap::new();
    for shard in active_shards(connection)? {
        if shard.keeps(node) {
            kept.entry(shard.ledger).or_default().push(shard);
        }
    }

    if kept.is_empty() {
        return Ok(Vec::new());
    }

    let mut callers = callers(connection)?;
    let mut routes = Vec::new();
    for (id, shards) in kept {
        let Some(ledger) = get(connection, id)? else {
            continue;
        };
        let copying = ledger.source.is_some();
        routes.push(LedgerRoute {
            terms: terms(connection, &ledger, callers.remove(&id).unwrap_or_default())?,
            shards: shards
                .iter()
                .map(|shard| route(connection, shard, copying))
                .collect::<Result<_>>()?,
        });
    }
    Ok(routes)
}

fn terms(connection: &Connection, ledger: &Ledger, clients: Vec<NodeId>) -> Result<LedgerTerms> {
    let terms = projects::terms(connection, ledger.project)?;
    let limit = |ceiling| terms.ledger_limit(ceiling);
    Ok(LedgerTerms {
        ledger: ledger.id,
        project: ledger.project,
        clients,
        max_bytes: ledger.max_bytes(),
        entry_bytes: limit(Ceiling::LedgerEntryKib) * KIB,
        append_rate: to_u32(limit(Ceiling::LedgerAppendRate), "ledger append rate")?,
        snapshot_bytes: limit(Ceiling::LedgerSnapshotMib) * MIB,
        keep_snapshots: ledger.keep_snapshots,
        hold_bytes: readers::has_any(connection, ledger)?.then(|| ledger.hold_bytes()),
        storage_full: quota::storage_full(
            connection,
            ledger.project,
            Limit::LedgerMib,
            stored_mib,
        )?,
        spent: spent(connection, &terms)?,
    })
}

fn route(connection: &Connection, shard: &Shard, copying: bool) -> Result<ShardRoute> {
    let settled = settled(shard);
    let (reached, epoch, ended) = if settled {
        Default::default()
    } else {
        let position = position(connection, shard.id)?;
        let reached = position.map_or(0, |position| position.next - 1);
        (reached, shard.epoch, shard.ended.clone())
    };
    Ok(ShardRoute {
        id: shard.id,
        number: shard.number,
        parent: shard.parent,
        opened: shard.opened,
        // The replicas are still those of the generation before, so a worker
        // that is asked again after another restore says so.
        generation: shard
            .recovering
            .as_ref()
            .map_or(shard.generation, |recovering| recovering.generation),
        sequencer: shard.sequencer,
        replicas: shard.replicas.clone(),
        previous: shard.previous.clone(),
        holder: shard
            .holder
            .as_ref()
            .map(|claimant| holder(connection, claimant))
            .transpose()?,
        settled,
        stopped: shard.stopped.clone(),
        reached,
        epoch,
        ended,
        reopen: shard.reopening,
        copying: copying || shard.restoring,
        faults: faults::replica_faults(connection, shard.id)?,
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

// The holder of a shard's claim as the sequencer last reported it, and whether
// its attempt still runs.
fn holder(connection: &Connection, claimant: &Claimant) -> Result<Holder> {
    let state = match claimant.writer {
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
    Ok(Holder {
        writer: claimant.writer,
        state,
        data: claimant.data.clone(),
    })
}
