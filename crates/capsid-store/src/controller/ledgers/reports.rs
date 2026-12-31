use capsid_core::units::MIB;
use capsid_database::Result;
use capsid_model::{
    NodeId,
    cluster::Labels,
    event::Detail,
    ledger::{Ledger, LedgerReport, Reported, SnapshotRef, State},
    time::UnixMillis,
    usage::{MILLI, Meter},
};

use crate::controller::{
    ControllerStore, events,
    ledgers::{get, objects, update},
    measures::{Counted, Counter},
    metering::{self, Owner},
};

// Who a ledger's meters bill.
pub(crate) fn owner(ledger: &Ledger) -> Owner {
    Owner::new(
        ledger.project,
        "ledger",
        ledger.id,
        ledger.name.as_str(),
        &Labels::default(),
    )
}

impl ControllerStore {
    // Takes what worker `node` said of the ledgers it sequences: where each
    // stands, its holder, what it stores, and the snapshots it keeps. Only the
    // sequencer of a ledger's newest generation is heard. A report whose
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
        for used in &report.ledgers {
            let Some(mut ledger) = get(&tx, used.ledger)? else {
                continue;
            };
            // Appends are billed whoever sequenced them, unless the ledger
            // was removed since.
            if ledger.state == State::Active && used.appends > 0 {
                let counted = Counted {
                    connection: &tx,
                    project: ledger.project,
                    object: ledger.id.to_string(),
                };
                counted.add(Counter::LedgerAppends, "", used.appends)?;
                counted.add(Counter::LedgerAppendBytes, "", used.append_bytes)?;
                let owner = owner(&ledger);
                let mib = used.append_bytes.saturating_mul(MILLI).div_ceil(MIB);
                let appends = used.appends.saturating_mul(MILLI);
                for (meter, amount) in [
                    (Meter::LedgerAppends, appends),
                    (Meter::LedgerAppendMib, mib),
                ] {
                    meters.add(&owner, meter.into(), now, amount)?;
                }
            }

            if ledger.state != State::Active
                || ledger.sequencer != Some(node)
                || ledger.generation != used.generation
            {
                continue;
            }

            let before = ledger.clone();
            ledger.reported = Some(Reported {
                generation: used.generation,
                next: used.next,
                first: used.first,
                epoch: used.epoch,
                holder: used.holder,
                stored_bytes: used.stored_bytes,
                at: now,
            });
            // A sequencer that lost a snapshot it took doesn't undo it.
            let newest = |snapshots: &[SnapshotRef]| snapshots.last().map(|known| known.index);
            if newest(&used.snapshots) >= newest(&ledger.snapshots) {
                ledger.snapshots.clone_from(&used.snapshots);
            }

            // The snapshots of one that a backup fills are only listed at the end.
            if !ledger.restoring {
                objects::sweep(&tx, ledger.id, &ledger.snapshots, now)?;
            }

            // Segments wholly below the trim point drop out.
            ledger
                .segments
                .retain(|segment| segment.end.is_none_or(|end| end >= used.first));
            // The time of a report changes on every one, so only what it
            // says decides whether to write.
            let mut compared = ledger.clone();
            if let (Some(after), Some(earlier)) = (&mut compared.reported, &before.reported) {
                after.at = earlier.at;
            }

            if compared != before {
                update(&tx, &ledger, now)?;
            }

            for worker in &used.damaged {
                let detail = Detail::ReplicaDamaged { worker: *worker };
                events::noted(&tx, &ledger, detail, now)?;
            }
        }

        meters.write(&tx)?;
        tx.commit()
    }
}
