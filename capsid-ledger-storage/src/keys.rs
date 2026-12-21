use std::{future::Future, pin::Pin};

use capsid_error::{Error, Result};
use capsid_host::secret::SealingKey;
use capsid_model::LedgerId;

pub type Asking<'a> = Pin<Box<dyn Future<Output = Result<SealingKey>> + Send + 'a>>;

// Where a worker gets the data key of a ledger it keeps, which only the
// leader holds.
pub trait LedgerKeys: Send + Sync {
    fn key(&self, ledger: LedgerId) -> Asking<'_>;
}

// A worker that reaches no leader, such as one in a unit test.
pub struct NoLedgerKeys;

impl LedgerKeys for NoLedgerKeys {
    fn key(&self, _ledger: LedgerId) -> Asking<'_> {
        Box::pin(async { Err(Error::busy("this worker has no controller to give keys")) })
    }
}
