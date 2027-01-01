use std::collections::BTreeSet;

use capsid_core::range;
use serde::{Deserialize, Serialize};

use crate::{
    Name, Validate,
    error::{Error, Result},
    ledger::{Assignment, many::MAX_REQUEST_SHARDS},
};

// How far a named reader is in a shard: it doesn't need the entries through
// `index` any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerReaderPosition"))]
#[serde(deny_unknown_fields)]
pub struct ReaderPosition {
    pub shard: u32,

    pub index: u64,
}

// What a named reader says of the shards that it reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerReaderReport"))]
#[serde(deny_unknown_fields)]
pub struct ReaderReport {
    pub positions: Vec<ReaderPosition>,
}

impl Validate for ReaderReport {
    fn validate(&self) -> Result<()> {
        range::check("positions", self.positions.len(), 0..=MAX_REQUEST_SHARDS)?;
        let shards: BTreeSet<u32> = self.positions.iter().map(|at| at.shard).collect();
        if shards.len() < self.positions.len() {
            return Err(Error::invalid("a reader has one position in each shard"));
        }
        Ok(())
    }
}

// A workload that reads a ledger, and for which trims wait.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerReader"))]
#[serde(deny_unknown_fields)]
pub struct Reader {
    pub name: Name,

    pub workload: Name,

    // The entries that it hasn't read, in all shards.
    pub behind: u64,
}

// Where a named reader is in one shard, and which of its replicas have it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardReader"))]
#[serde(deny_unknown_fields)]
pub struct ShardReader {
    pub name: Name,

    pub index: u64,

    // Unset unless its binding has `assign`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<Assignment>,
}
