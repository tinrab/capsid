use std::{future::Future, pin::Pin};

#[cfg(feature = "testing")]
use capsid_error::Error;
use capsid_error::Result;
use capsid_host::secret::SealingKey;
use capsid_model::LedgerId;

pub type Asking<'a> = Pin<Box<dyn Future<Output = Result<SealingKey>> + Send + 'a>>;

// Where a worker gets the data key of a ledger it keeps, which only the
// leader holds.
pub trait LedgerKeys: Send + Sync {
    fn key(&self, ledger: LedgerId) -> Asking<'_>;
}

// A worker that reaches no leader.
#[cfg(feature = "testing")]
pub struct NoLedgerKeys;

#[cfg(feature = "testing")]
impl LedgerKeys for NoLedgerKeys {
    fn key(&self, _ledger: LedgerId) -> Asking<'_> {
        Box::pin(async { Err(Error::busy("this worker has no controller to give keys")) })
    }
}
