mod channel;
mod creation;
mod pool_claims;
mod request;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::{
    path::{Path, PathBuf},
    time::Instant,
};

use capsid_artifact::ArtifactCache;
use capsid_error::{Error, Result};
use capsid_host::secret::Keyring;
use capsid_model::{
    Instance, InstanceSpec, PullPolicy, RequestId, RunSpec,
    time::{BootTime, UnixMillis},
};
use capsid_placement::reservation::Reservations;
use capsid_preparation::{
    self as preparation,
    acquisition::{self, Selection},
    pruning::Pruner,
    pull::{AcquisitionAdmission as _, Puller},
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use capsid_volume as volume;
use capsid_worker::{Worker, management};

#[cfg(any(test, feature = "testing"))]
pub use crate::request::execute;
pub use crate::{
    channel::{Channel, ExecutionHandle},
    creation::Destination,
    pool_claims::PoolClaimWaiters,
    request::{InstanceUse, Job, Reply, Request, reject_internal},
};

// What the control actor owns and lends to requests and controllers as a `Context`.
pub struct Core {
    pub root: PathBuf,
    pub store: ControllerStore,
    pub worker: Worker,
    pub images: preparation::Controller,
    pub pulls: Puller,
    pub pruner: Pruner,
    pub management: management::Controller,
    pub pool_claims: PoolClaimWaiters,
    pub keyring: Keyring,
}

impl Core {
    pub fn context(&mut self) -> Result<Context<'_>> {
        Ok(Context {
            root: &self.root,
            store: &mut self.store,
            worker: &mut self.worker,
            images: &mut self.images,
            pulls: &mut self.pulls,
            pruner: &mut self.pruner,
            management: &mut self.management,
            pool_claims: &mut self.pool_claims,
            keyring: &self.keyring,
            now: Instant::now(),
            wall: UnixMillis::now(),
            boot: capsid_host::boot_time()?,
        })
    }
}

pub struct Context<'a> {
    pub root: &'a Path,
    pub store: &'a mut ControllerStore,
    pub worker: &'a mut Worker,
    pub images: &'a mut preparation::Controller,
    pub pulls: &'a mut Puller,
    pub pruner: &'a mut Pruner,
    pub management: &'a mut management::Controller,
    pub pool_claims: &'a mut PoolClaimWaiters,
    pub keyring: &'a Keyring,
    pub now: Instant,
    pub wall: UnixMillis,
    pub boot: BootTime,
}

impl Context<'_> {
    // Returns the helper reservations: file management and volume provisioning.
    pub fn refresh_admission(&mut self) -> Result<Reservations> {
        // An unreadable owner must never leave a previously smaller budget usable.
        self.worker.reserve_auxiliary(None);
        self.worker.reserve_acquisitions(self.pulls.reservations());
        let helpers =
            self.management.reservations()? + volume::reservations(self.root, self.store)?;
        let resources = self.images.reservations()? + helpers;
        self.worker
            .reserve_publications(self.store.publication_memory_mib()?);
        self.worker.reserve_auxiliary(Some(resources));
        Ok(helpers)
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
            Selection::Ready { image, .. } => Ok((
                image.manifest.clone(),
                run.resolve(&image.id, &image.defaults)?,
            )),
            Selection::Pending(_) => Err(Error::conflict(
                "the image is still being prepared; retry once its preparation is ready",
            )),
        }
    }

    // Whether the instance's current attempt has stopped, on this host or on its worker.
    pub fn instance_terminated(&self, instance: &Instance) -> Result<bool> {
        if instance.worker.is_some() {
            Ok(self.store.remote_restart_ready(instance)?)
        } else {
            self.worker.instance_terminated(instance)
        }
    }

    // Like `instance_terminated`; locally it also checks that the retained disk or
    // container the next attempt reuses is still there.
    pub fn restart_ready(&self, instance: &Instance) -> Result<bool> {
        if instance.worker.is_some() {
            Ok(self.store.remote_restart_ready(instance)?)
        } else {
            self.worker.restart_ready(instance)
        }
    }

    // Like `instance_terminated`, and a worker's completion logs have also reached the
    // controller, so the attempt's outcome can be recorded.
    pub fn instance_completed(&self, instance: &Instance) -> Result<bool> {
        if instance.worker.is_some() {
            Ok(self.store.remote_completion_ready(instance)?)
        } else {
            self.worker.instance_terminated(instance)
        }
    }
}
