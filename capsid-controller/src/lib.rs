mod channel;
mod pending;
mod request;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use capsid_model::time::{BootTime, UnixMillis};

use capsid_host::secret::HostKey;
use capsid_placement::reservation::Reservations;
use capsid_store::ControllerStore;
pub use channel::{Channel, ExecutionHandle};
pub use pending::Pending;
#[cfg(any(test, feature = "testing"))]
pub use request::execute;
pub use request::{InstanceUse, Job, Reply, Request};

use capsid_error::Result;
use capsid_preparation::{self as preparation, pruning, pull};
use capsid_template::files;
use capsid_volume as volume;
use capsid_worker::{Worker, management};

// What the control actor owns and lends to requests and controllers as a `Context`.
pub struct Core {
    pub root: PathBuf,
    pub store: ControllerStore,
    pub worker: Worker,
    pub images: preparation::Controller,
    pub pulls: pull::Controller,
    pub pruner: pruning::Controller,
    pub management: management::Controller,
    pub pool_claims: Pending,
    pub secret_key: Option<Arc<HostKey>>,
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
            secret_key: self.secret_key.as_deref(),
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
    pub pulls: &'a mut pull::Controller,
    pub pruner: &'a mut pruning::Controller,
    pub management: &'a mut management::Controller,
    pub pool_claims: &'a mut Pending,
    pub secret_key: Option<&'a HostKey>,
    pub now: Instant,
    pub wall: UnixMillis,
    pub boot: BootTime,
}

impl Context<'_> {
    // Returns the helper reservations: file management, volume provisioning, and template files.
    pub fn refresh_admission(&mut self) -> Result<Reservations> {
        let admission = self.worker.admission_mut();
        // An unreadable owner must never leave a previously smaller budget usable.
        admission.auxiliary = None;
        admission.acquisitions = self.pulls.reservations();
        let helpers = self.management.reservations()?
            + volume::controller::reservations(self.root, self.store)?
            + files::reservations(self.root, self.store)?;
        let resources = self.images.reservations()? + helpers;
        let admission = self.worker.admission_mut();
        admission.publication_memory_mib = self.store.publication_memory_mib()?;
        admission.auxiliary = Some(resources);
        Ok(helpers)
    }
}
