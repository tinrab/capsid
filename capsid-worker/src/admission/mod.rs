mod capacity;

use capsid_error::Result;
use capsid_model::InstanceSpec;
use capsid_network as network;
use capsid_placement::{
    Demand,
    reservation::{Footprint, Reservations},
};

// What the worker holds besides its instances. `None` holds every admission
// back until the owners can be read again.
pub(crate) struct Admission {
    pub(crate) management: Option<Reservations>,

    pub(crate) volumes: Option<Reservations>,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            management: Some(Reservations::default()),
            volumes: Some(Reservations::default()),
        }
    }
}

pub fn reserved_memory_mib(spec: &InstanceSpec) -> Result<u64> {
    let demand = Demand::from(spec);
    let footprint = Footprint::from(&demand);
    Ok(footprint.memory_mib(
        footprint.supervisor_memory_mib(),
        network::Budget::load()?.memory_mib(),
    ))
}
