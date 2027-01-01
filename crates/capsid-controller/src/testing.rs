use std::{fs, mem};

use capsid_attempt::network::NetworkOptions;
use capsid_authority::Authority;
use capsid_error::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_preparation::requests::ImageRequests;
use capsid_store::ControllerStore;
use capsid_worker::{HostBudget, MemoryOptions};

use crate::{Admission, Core};

// A controller core over a fresh state directory, as the control actor owns it.
pub fn core(state: &StateRoot) -> Result<Core> {
    fs::create_dir_all(state)?;
    let store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let admission = Admission::new(
        state.clone(),
        HostBudget::open(state, MemoryOptions::default())?,
        NetworkOptions::default().dns_upstream,
    );
    Ok(Core {
        root: state.clone(),
        store,
        admission,
        images: ImageRequests::create(state, Default::default(), None)?,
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
