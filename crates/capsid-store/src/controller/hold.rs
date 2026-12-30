use capsid_database::Result;
use capsid_model::time::UnixMillis;

use crate::controller::ControllerStore;

impl ControllerStore {
    // Since when nothing may be deleted because this state doesn't name it.
    pub fn held_since(&self) -> Result<Option<UnixMillis>> {
        self.connection.held_since()
    }

    // Takes the state that a restore or a rebuild made as the right one.
    pub fn accept_restore(&mut self) -> Result<()> {
        let tx = self.connection.write()?;
        tx.end_hold()?;
        tx.commit()
    }
}
