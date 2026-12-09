use std::mem;

use capsid_artifact::ArtifactCache;
use capsid_authority::Authority;
use capsid_error::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::RuntimeMode;
use capsid_preparation::{self as preparation, BuilderConcurrency, pruning::Pruner, pull::Puller};
use capsid_runtime::testing::drivers;
use capsid_store::ControllerStore;
use capsid_worker::{
    management::{self, Disposal},
    testing::worker,
};

use crate::Core;

// A controller core over a fresh state directory, as the control actor owns it.
pub fn core(state: &StateRoot) -> Result<Core> {
    let worker = worker(state)?;
    let images = preparation::Controller::open(
        state,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        None,
        BuilderConcurrency::default(),
    )?;
    let management = management::Controller::open(
        state,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        None,
        Disposal::Release,
    )?;
    let store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    ArtifactCache::create(state, None)?;
    Ok(Core {
        root: state.clone(),
        store,
        worker,
        images,
        pruner: Pruner::open(state)?,
        pulls: Puller::open(state, Default::default())?,
        management,
        pool_claims: Default::default(),
        failures: Default::default(),
        keyring: Keyring::default(),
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
