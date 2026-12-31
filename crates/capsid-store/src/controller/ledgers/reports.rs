use capsid_core::units::MIB;
use capsid_database::Result;
use capsid_model::{
    LedgerId, Name, NodeId, ProjectId,
    cluster::Labels,
    event::Detail,
    ledger::{LedgerReport, Position, Shard, ShardState, ShardUse, SnapshotRef},
    time::UnixMillis,
    usage::{MILLI, Meter},
};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, events,
    ledgers::{get_shard, lineage, objects, shards::put_position, update_shard},
    measures::{Counted, Counter},
    metering::{self, Owner},
};

// Who a ledger's meters bill.
pub(crate) fn owner(project: ProjectId, ledger: LedgerId, name: &Name) -> Owner {
    Owner::new(project, "ledger", ledger, name.as_str(), &Labels::default())
}

// Takes where a shard stands, by its newest sequencer.
fn stands(
    connection: &Connection,
    mut shard: Shard,
    used: &ShardUse,
    now: UnixMillis,
) -> Result<()> {
    let position = Position {
        generation: used.generation,
        first: used.first,
        next: used.next,
        stored_bytes: used.stored_bytes,
        at: now,
    };
    put_position(connection, shard.id, &position)?;
    let ends = used.ended.is_some() && shard.ended != used.ended;
    shard.epoch = used.epoch;
    shard.holder.clone_from(&used.holder);
    if ends {
        shard.ended.clone_from(&used.ended);
    }

    // A sequencer that lost a snapshot it took doesn't undo it.
    let newest = |snapshots: &[SnapshotRef]| snapshots.last().map(|known| known.index);
    if newest(&used.snapshots) >= newest(&shard.snapshots) {
        shard.snapshots.clone_from(&used.snapshots);
    }

    // The snapshots of one that a backup fills are only listed at the end.
    if !shard.restoring {
        objects::trim(connection, shard.id, &shard.snapshots)?;
    }

    // Segments wholly below the trim point drop out.
    shard
        .segments
        .retain(|segment| segment.end.is_none_or(|end| end >= used.first));
    update_shard(connection, &mut shard, now)?;
    if ends {
        lineage::open_successors(connection, &shard, now)?;
    }

    for worker in &used.damaged {
        let detail = Detail::ReplicaDamaged { worker: *worker };
        events::noted(connection, &shard, detail, now)?;
    }
    Ok(())
}

impl ControllerStore {
    // Takes what worker `node` said of the shards it sequences: where each
    // stands, its holder, what it stores, and the snapshots it keeps. Only the
    // sequencer of a shard's newest generation is heard. A report whose
    // sequence number the worker already sent was taken then.
    pub fn report_ledgers(
        &mut self,
        node: NodeId,
        report: &LedgerReport,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        if !metering::first(&tx, &format!("{node}/ledgers"), report.sequence, now)? {
            return Ok(());
        }

        let mut meters = metering::Ledger::open(&tx)?;
        for used in &report.shards {
            let Some(shard) =
                get_shard(&tx, used.shard)?.filter(|shard| shard.state == ShardState::Active)
            else {
                continue;
            };
            // Appends are billed whoever sequenced them.
            if used.appends > 0 {
                let counted = Counted {
                    connection: &tx,
                    project: shard.project,
                    object: shard.ledger.to_string(),
                };
                counted.add(Counter::LedgerAppends, "", used.appends)?;
                counted.add(Counter::LedgerAppendBytes, "", used.append_bytes)?;
                let owner = owner(shard.project, shard.ledger, &shard.name);
                let mib = used.append_bytes.saturating_mul(MILLI).div_ceil(MIB);
                let appends = used.appends.saturating_mul(MILLI);
                for (meter, amount) in [
                    (Meter::LedgerAppends, appends),
                    (Meter::LedgerAppendMib, mib),
                ] {
                    meters.add(&owner, meter.into(), now, amount)?;
                }
            }

            if shard.sequencer == Some(node) && shard.generation == used.generation {
                stands(&tx, shard, used, now)?;
            }
        }

        meters.write(&tx)?;
        tx.commit()
    }
}
