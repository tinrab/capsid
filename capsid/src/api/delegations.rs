use std::{
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use capsid_model::{NodeId, access::Principal};
use capsid_p2p::PeerId;

use crate::error::{Error, Result};

// Longer than a delegation's grant, so a client that received one in time can
// still open its stream.
const LIFETIME: Duration = Duration::from_secs(120);

const MAX_DELEGATIONS: usize = 4096;

struct Issued {
    principal: Principal,
    proxy: NodeId,
    peer: PeerId,
    at: Instant,
}

// The relays named by delegations this daemon issued over libp2p, with the
// caller each went to. A peer data stream opens only to one of them, for the
// same caller, while the delegation is live.
#[derive(Default)]
pub(crate) struct Delegations {
    issued: Mutex<Vec<Issued>>,
}

impl Delegations {
    pub(crate) fn issue(&self, principal: &Principal, proxy: NodeId, peer: PeerId) -> Result<()> {
        self.issue_at(principal, proxy, peer, Instant::now())
    }

    pub(crate) fn admit(&self, principal: &Principal, proxy: NodeId, peer: PeerId) -> Result<()> {
        self.admit_at(principal, proxy, peer, Instant::now())
    }

    fn issue_at(
        &self,
        principal: &Principal,
        proxy: NodeId,
        peer: PeerId,
        now: Instant,
    ) -> Result<()> {
        let mut issued = self.issued.lock().unwrap_or_else(PoisonError::into_inner);
        issued.retain(|entry| now.saturating_duration_since(entry.at) < LIFETIME);
        if issued.len() >= MAX_DELEGATIONS {
            return Err(Error::busy("too many open delegations; retry later"));
        }

        issued.push(Issued {
            principal: principal.clone(),
            proxy,
            peer,
            at: now,
        });
        Ok(())
    }

    fn admit_at(
        &self,
        principal: &Principal,
        proxy: NodeId,
        peer: PeerId,
        now: Instant,
    ) -> Result<()> {
        let issued = self.issued.lock().unwrap_or_else(PoisonError::into_inner);
        if issued.iter().any(|entry| {
            entry.principal == *principal
                && entry.proxy == proxy
                && entry.peer == peer
                && now.saturating_duration_since(entry.at) < LIFETIME
        }) {
            return Ok(());
        }

        Err(Error::denied(
            "peer data needs a live delegation issued to this caller for that relay",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use capsid_model::{
        NodeId,
        access::{Principal, TokenId},
    };
    use capsid_p2p::PeerId;

    use super::{Delegations, LIFETIME};

    #[test]
    fn test_peer_data_opens_only_to_a_live_delegation_of_the_same_caller() {
        let delegations = Delegations::default();
        let (proxy, peer) = (NodeId::new(), PeerId::random());
        let other = Principal::Token {
            id: TokenId::new(),
            name: "other".into(),
        };
        let start = Instant::now();
        assert!(
            delegations
                .admit_at(&Principal::Root, proxy, peer, start)
                .is_err()
        );
        assert!(
            delegations
                .issue_at(&Principal::Root, proxy, peer, start)
                .is_ok()
        );
        assert!(
            delegations
                .admit_at(&Principal::Root, proxy, peer, start)
                .is_ok()
        );
        assert!(delegations.admit_at(&other, proxy, peer, start).is_err());
        assert!(
            delegations
                .admit_at(&Principal::Root, NodeId::new(), peer, start)
                .is_err()
        );
        assert!(
            delegations
                .admit_at(&Principal::Root, proxy, PeerId::random(), start)
                .is_err()
        );
        let later = start + LIFETIME + Duration::from_secs(1);
        assert!(
            delegations
                .admit_at(&Principal::Root, proxy, peer, later)
                .is_err()
        );
    }
}
