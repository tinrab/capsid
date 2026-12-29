use std::time::Instant;

use capsid_acme::Challenges;
use capsid_artifact::ArtifactCache;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{InstanceSpec, PullPolicy, RequestId, RunSpec, time::UnixMillis};
use capsid_preparation::{
    self as preparation,
    acquisition::{self, Selection},
    pruning::Pruner,
    pull::{AcquisitionAdmission as _, Puller},
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;

use crate::{Admission, Failures, PoolClaimWaiters};

// What the control actor owns and lends to requests and controllers as a `Context`.
pub struct Core {
    pub root: StateRoot,

    pub store: ControllerStore,

    pub admission: Admission,

    pub images: preparation::Controller,

    pub pulls: Puller,

    pub pruner: Pruner,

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
            pulls: &mut self.pulls,
            pruner: &mut self.pruner,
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

    pub images: &'a mut preparation::Controller,

    pub pulls: &'a mut Puller,

    pub pruner: &'a mut Pruner,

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
        // An unreadable owner must never leave a previously smaller budget usable.
        self.admission.reserve_images(None);
        self.admission
            .reserve_publications(self.store.publication_memory_mib()?);
        self.refresh_images()
    }

    // Pulls and builds use the host without a commit that says so.
    pub fn refresh_images(&mut self) -> Result<()> {
        self.admission.reserve_images(None);
        self.admission
            .reserve_acquisitions(self.pulls.reservations());
        self.admission
            .reserve_images(Some(self.images.reservations()?));
        Ok(())
    }

    // Resolves a run whose image is already prepared, as a pool's or a durable
    // class's is, to the manifest it was selected with and its instance spec.
    // The cache lock keeps a prune that is already running from deleting the
    // image between its roots and the record that pins it.
    pub fn resolve_prepared(&self, run: &RunSpec) -> Result<(ContentDigest, InstanceSpec)> {
        let _guard = ArtifactCache::open(self.root).try_lock()?;
        let lineage = self.store.lineage(self.store.project())?;
        match acquisition::select(
            self.images,
            &lineage,
            &run.launch.image,
            run.launch.runtime,
            PullPolicy::Never,
            RequestId::new(),
        )? {
            Selection::Ready { image, .. } => Ok((image.manifest.clone(), run.resolve(&image)?)),
            Selection::Pending(_) => Err(Error::conflict(
                "the image is still being prepared; retry once its preparation is ready",
            )),
        }
    }
}
