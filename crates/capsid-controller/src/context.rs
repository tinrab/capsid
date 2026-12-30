use std::time::Instant;

use capsid_acme::Challenges;
use capsid_error::Result;
use capsid_fault as fault;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::time::UnixMillis;
use capsid_preparation::requests::{ImageAdmission as _, ImageRequests};
use capsid_store::ControllerStore;

use crate::{Admission, Failures, PoolClaimWaiters};

// What the control actor owns and lends to requests and controllers as a `Context`.
pub struct Core {
    pub root: StateRoot,

    pub store: ControllerStore,

    pub admission: Admission,

    pub images: ImageRequests,

    pub pool_claims: PoolClaimWaiters,

    pub failures: Failures,

    pub keyring: Keyring,

    pub challenges: Challenges,
}

impl Core {
    pub fn context(&mut self) -> Result<Context<'_>> {
        Ok(Context {
            root: &self.root,
            store: &mut self.store,
            admission: &mut self.admission,
            images: &mut self.images,
            pool_claims: &mut self.pool_claims,
            failures: &mut self.failures,
            keyring: &self.keyring,
            challenges: &self.challenges,
            now: Instant::now(),
            wall: fault::wall_clock(&self.root),
        })
    }
}

pub struct Context<'a> {
    pub root: &'a StateRoot,

    pub store: &'a mut ControllerStore,

    pub admission: &'a mut Admission,

    pub images: &'a mut ImageRequests,

    pub pool_claims: &'a mut PoolClaimWaiters,

    pub failures: &'a mut Failures,

    pub keyring: &'a Keyring,

    // The TLS-ALPN-01 challenges the leader's ACME orders wait on.
    pub challenges: &'a Challenges,

    pub now: Instant,

    pub wall: UnixMillis,
}

impl Context<'_> {
    pub fn refresh_admission(&mut self) -> Result<()> {
        self.admission.hold_images(self.images.reservations());
        self.refresh_publications()
    }

    // An owner that can't be read must never leave a budget usable that was
    // smaller before.
    pub fn refresh_publications(&mut self) -> Result<()> {
        let memory_mib = self.store.publication_memory_mib();
        self.admission
            .reserve_publications(memory_mib.as_ref().ok().copied());
        memory_mib?;
        Ok(())
    }
}
