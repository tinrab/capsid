mod cleanup;
pub mod command;
mod control_addresses;
mod daemons;
mod lease;
mod pasta;
mod policy;
mod preflight;
pub mod protection;
mod slots;
mod uplink;

use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::AttemptId;

pub use cleanup::cleanup;
pub use daemons::owned_lease;
pub use lease::{GuestLink, LeaseRecord, NetworkLease, NetworkPlan, Uplink};
pub use pasta::run_uplink;
pub use policy::Budget;
pub use preflight::{preflight, preflight_private};

// A fault-injection point on the way through network setup or teardown.
#[derive(Clone, Copy)]
struct FaultPoint<'a> {
    root: &'a StateRoot,

    attempt: AttemptId,
}

impl FaultPoint<'_> {
    fn reach(self, name: &str) -> Result<()> {
        capsid_fault::point(self.root, name, self.attempt)
    }
}
