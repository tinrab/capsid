use std::num::NonZeroU16;

use capsid_core::{range, units::HOUR_MS};
use capsid_model::Name;

use crate::{
    error::{Error, Result},
    steps::{Kind, MAX_STEPS, Step},
};

pub const MAX_CLIENTS: u16 = 64;

pub const MAX_SEEDS: u16 = 1_000;

const MAX_DURATION_MS: u64 = HOUR_MS;

// What to test, and for how long.
pub struct Plan {
    // The workload whose replicas are the database.
    pub workload: Name,

    // Where each of them answers its clients.
    pub port: NonZeroU16,

    // The ledger that the database keeps its data in; without a name, the only
    // one that the replicas append to.
    pub ledger: Option<Name>,

    pub clients: u16,

    pub duration_ms: u64,

    // One run for each.
    pub seeds: Vec<u64>,

    // What can't hit this database, beside what its runtime rules out.
    pub without: Vec<Kind>,

    // Takes the place of the steps that a seed makes.
    pub steps: Option<Vec<Step>>,
}

impl Plan {
    pub fn check(&self) -> Result<()> {
        range::check("clients", self.clients, 1..=MAX_CLIENTS)?;
        range::check("duration_ms", self.duration_ms, 1..=MAX_DURATION_MS)?;
        if self.seeds.is_empty() || self.seeds.len() > usize::from(MAX_SEEDS) {
            return Err(Error::invalid(format!(
                "a check has between 1 and {MAX_SEEDS} seeds"
            )));
        }

        if self
            .steps
            .as_ref()
            .is_some_and(|steps| steps.len() > MAX_STEPS)
        {
            return Err(Error::invalid(format!(
                "a check has at most {MAX_STEPS} steps"
            )));
        }
        Ok(())
    }
}
