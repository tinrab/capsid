// The ledgers that lost every worker that kept their entries, and how a backup
// brings them back.

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    LedgerId,
    ledger::{Ledger, State},
    time::UnixMillis,
};

use crate::controller::{
    ControllerStore,
    ledgers::{get, update},
};

const LIST_LOST_LEDGERS: &str = "
    SELECT record FROM ledgers
    WHERE json_extract(record, '$.state') = 'lost'
        OR json_extract(record, '$.state') = 'active' AND json_extract(record, '$.restoring') = 1
    ORDER BY rowid";

impl ControllerStore {
    // Those that are lost, and those that a backup is bringing back.
    pub fn lost_ledgers(&self) -> Result<Vec<Ledger>> {
        records::list(&self.connection, LIST_LOST_LEDGERS, [])
    }

    // Gives a lost ledger new workers, whose sequencer takes only what a backup
    // has of it until `ledger_restored`.
    pub fn restore_ledger(&mut self, ledger: LedgerId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut ledger = lost(get(&tx, ledger)?)?;
        if ledger.state == State::Lost {
            ledger.state = State::Active;
            ledger.restoring = true;
            ledger.segments.clear();
            ledger.snapshots.clear();
            ledger.recovering = None;
            ledger.reported = None;
            ledger.waiting = Some("the leader has not yet chosen its workers".to_owned());
            update(&tx, &ledger, now)?;
        }

        tx.commit()
    }

    // Lets every call to a ledger in, since all that the backup had is there.
    pub fn ledger_restored(&mut self, ledger: LedgerId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut ledger = lost(get(&tx, ledger)?)?;
        ledger.restoring = false;
        update(&tx, &ledger, now)?;
        tx.commit()
    }
}

fn lost(ledger: Option<Ledger>) -> Result<Ledger> {
    ledger
        .filter(|ledger| ledger.state == State::Lost || ledger.restoring)
        .ok_or_else(|| StoreError::conflict("the ledger was removed while it came back"))
}
