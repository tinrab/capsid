mod commits;
mod connection;
mod database;
mod fence;
mod group;
mod hold;
mod load;
mod log;
mod replica;
mod snapshot;
mod status;
mod succession;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod work;

pub use commits::{Commits, READ_WAIT_TIMEOUT};
pub use connection::{ReplicatedConnection, Transaction};
pub use database::registry_path;
pub use fence::{Fenced, Peers};
pub use load::{Loads, Order, REPORT_TTL, Received};
pub use log::{Joining, check_recovery_projection, log_path, prepare_join, replaced_path};
pub use replica::{Authority, FIRST_MEMBER, Leadership};
pub use snapshot::{
    Backup, RestoredSnapshot, read_header, restore_snapshot, snapshot_id, write_snapshot,
};
pub use status::ControllerStatus;
pub use succession::{
    ADMIT_CONTROLLER, OffsiteSource, Succession, Successor, Survivor, inspect_survivor, rebuild,
};
pub use work::Changed;

// The controller schema, for tests that build a controller database by hand.
#[cfg(any(test, feature = "testing"))]
pub const CONTROLLER_SCHEMA: &str = database::CONTROLLER;

#[cfg(test)]
mod tests;
