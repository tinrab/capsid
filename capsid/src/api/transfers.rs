use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use capsid_model::{TransferId, access::Principal};

use crate::error::{Error, Result};

// Longer than an upload's cache lease, so a transfer keeps its owner for as
// long as its objects can be used.
const RETENTION: Duration = Duration::from_secs(2 * 60 * 60);

const MAX_TRANSFERS: usize = 4096;

// The caller that first used each transfer on this daemon. Another caller
// that names the same transfer ID is refused, so it cannot publish or consume
// uploads it did not make.
#[derive(Default)]
pub(crate) struct Transfers {
    owners: Mutex<HashMap<TransferId, (Principal, Instant)>>,
}

impl Transfers {
    pub(crate) fn claim(&self, transfer: TransferId, principal: &Principal) -> Result<()> {
        self.claim_at(transfer, principal, Instant::now())
    }

    fn claim_at(&self, transfer: TransferId, principal: &Principal, now: Instant) -> Result<()> {
        let mut owners = self.owners.lock().unwrap_or_else(PoisonError::into_inner);
        owners.retain(|_, (_, seen)| now.saturating_duration_since(*seen) < RETENTION);
        let full = owners.len() >= MAX_TRANSFERS;
        match owners.get_mut(&transfer) {
            Some((owner, seen)) if owner == principal => {
                *seen = now;
                Ok(())
            }
            Some(_) => Err(Error::denied("this transfer belongs to another caller")),
            None if full => Err(Error::busy("too many open transfers; retry later")),
            None => {
                owners.insert(transfer, (principal.clone(), now));
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use capsid_model::{
        TransferId,
        access::{Principal, TokenId},
    };

    use super::{RETENTION, Transfers};

    #[test]
    fn test_a_transfer_belongs_to_the_caller_that_first_used_it() {
        let transfers = Transfers::default();
        let transfer = TransferId::new();
        let other = Principal::Token {
            id: TokenId::new(),
            name: "other".into(),
        };
        let start = Instant::now();
        assert!(
            transfers
                .claim_at(transfer, &Principal::Root, start)
                .is_ok()
        );
        assert!(
            transfers
                .claim_at(transfer, &Principal::Root, start)
                .is_ok()
        );
        assert!(transfers.claim_at(transfer, &other, start).is_err());
        let later = start + RETENTION + Duration::from_secs(1);
        assert!(transfers.claim_at(transfer, &other, later).is_ok());
    }
}
