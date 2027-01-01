// Tests a database that runs on Capsid: clients use it at every replica while
// faults hit it, and the history of what they asked and what it answered is
// checked at the end.

mod api;
mod clients;
mod contract;
mod error;
mod follower;
mod http;
mod keys;
mod nemesis;
mod plan;
mod recorder;
mod report;
mod run;
mod steps;
mod subject;

pub use contract::Extra;
pub use error::{Error, Result};
pub use plan::{MAX_CLIENTS, MAX_SEEDS, Plan, Service};
pub use report::{Coverage, Followed, Hit, Report, Splitting, Taken, Verdict};
pub use run::check;
pub use steps::{Action, Kind, Step, Target};
