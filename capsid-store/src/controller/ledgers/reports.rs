use capsid_database::Result;
use capsid_model::{
    NodeId,
    ledger::{LedgerReport, Reported, State},
    time::UnixMillis,
};

use crate::controller::{
    ControllerStore,
    ledgers::{load, save},
    metering,
};

impl ControllerStore {
    // Takes what worker `node` said of the ledgers it sequences: where each
    // stands, its holder, what it stores, and its latest snapshot. Only the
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

        for used in &report.ledgers {
            let Ok(mut ledger) = load(&tx, used.ledger) else {
                continue;
            };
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
            if let Some(snapshot) = &used.snapshot
                && ledger
                    .snapshot
                    .as_ref()
                    .is_none_or(|known| known.index < snapshot.index)
            {
                ledger.snapshot = Some(snapshot.clone());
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
                save(&tx, &ledger)?;
            }
        }

        tx.commit()?;
        Ok(())
    }
}
