use std::{mem, path::Path};

use capsid_host::StateLayout;
use capsid_model::RuntimeMode;
use capsid_store::{Authority, ControllerStore};
use capsid_vmm::{Drivers, Firecracker};

use crate::{controller::Core, management::{self, Disposal}, preparation::{self, BuilderConcurrency}, pruning, pull, worker::{Worker, WorkerConfig}};
use capsid_artifact::ArtifactCache;

pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

// Drivers that are never executed.
pub(crate) fn drivers() -> Drivers {
    Drivers {
        executable: "/unused/capsid".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
    }
}

pub(crate) fn worker(state: &Path) -> capsid_error::Result<Worker> {
    Worker::open(WorkerConfig::new(
        state.to_owned(),
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
    ))
}

// A controller core over a fresh state directory, as the control actor owns it.
pub(crate) fn core(state: &Path) -> capsid_error::Result<Core> {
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
    ArtifactCache::configure(state, None)?;
    Ok(Core {
        root: state.to_owned(),
        store,
        worker,
        images,
        pruner: pruning::Controller::open(state)?,
        pulls: pull::Controller::open(state, Default::default())?,
        management,
        pool_claims: Default::default(),
        secret_key: None,
    })
}

// Drops the core's controller store before opening it again: a store opened
// while another handle is alive shares that live group instead of replaying.
pub(crate) fn reopen_store(core: &mut Core) -> capsid_error::Result<()> {
    drop(mem::replace(
        &mut core.store,
        ControllerStore::open(&Authority::ephemeral()?)?,
    ));
    core.store = ControllerStore::open(&Authority::isolated(&core.root.controller_db())?)?;
    Ok(())
}
