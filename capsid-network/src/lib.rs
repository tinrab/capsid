mod cleanup;
mod command;
mod control_addresses;
mod daemons;
mod lease;
mod policy;
mod preflight;
pub mod protection;
mod slots;
#[cfg(test)]
mod testing;
mod uplink;

use std::path::Path;

use capsid_error::Result;
use capsid_model::AttemptId;

pub use cleanup::cleanup;
pub use daemons::owned_lease;
pub use lease::{GuestLink, LeaseRecord, NetworkLease, NetworkPlan, Uplink};
pub use policy::Budget;
pub use preflight::{preflight, preflight_private};

// A fault-injection point on the way through network setup or teardown.
#[derive(Clone, Copy)]
struct FaultPoint<'a> {
    root: &'a Path,
    attempt: AttemptId,
}

impl FaultPoint<'_> {
    fn reach(self, name: &str) -> Result<()> {
        capsid_fault::point(self.root, name, self.attempt)
    }
}
