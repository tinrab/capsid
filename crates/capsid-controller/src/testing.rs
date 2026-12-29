use std::mem;

use capsid_artifact::ArtifactCache;
use capsid_attempt::network::NetworkOptions;
use capsid_authority::Authority;
use capsid_error::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::RuntimeMode;
use capsid_preparation::{self as preparation, BuilderConcurrency, pruning::Pruner, pull::Puller};
use capsid_runtime::testing::drivers;
use capsid_store::ControllerStore;
use capsid_worker::{HostBudget, MemoryOptions};

use crate::{Admission, Core};

// A controller core over a fresh state directory, as the control actor owns it.
pub fn core(state: &StateRoot) -> Result<Core> {
    let images = preparation::Controller::open(
        state,
        RuntimeMode::Confined,
        drivers(),
        None,
        BuilderConcurrency::default(),
    )?;
    let store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    ArtifactCache::create(state, None)?;
    let admission = Admission::new(
        state.clone(),
        HostBudget::open(state, MemoryOptions::default())?,
        NetworkOptions::default().dns_upstream,
    );
    Ok(Core {
        root: state.clone(),
        store,
        admission,
        images,
        pruner: Pruner::open(state)?,
        pulls: Puller::open(state, Default::default())?,
        pool_claims: Default::default(),
        failures: Default::default(),
        keyring: Keyring::default(),
        challenges: Default::default(),
    })
}

// Drops the core's controller store before opening it again: a store opened
// while another handle is alive shares that live group instead of replaying.
pub fn reopen_store(core: &mut Core) -> Result<()> {
    drop(mem::replace(
        &mut core.store,
        ControllerStore::open(&Authority::ephemeral()?)?,
    ));
    core.store = ControllerStore::open(&Authority::isolated(&core.root.controller_db())?)?;
    Ok(())
}
