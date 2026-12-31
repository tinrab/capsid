// Requests for many shards of a ledger at once.

use std::collections::BTreeSet;

use capsid_core::{Category, is_default, range};
use serde::{Deserialize, Serialize};

use crate::{
    RequestId,
    error::{Error, Result},
    ledger::{Appended, MAX_PAGE_ENTRIES, PageHeader, Tail, WriteFailure},
};

// The most shards that one request reads or confirms.
pub const MAX_REQUEST_SHARDS: usize = 1000;

fn check_shards(shards: impl ExactSizeIterator<Item = u32>) -> Result<()> {
    range::check("shards", shards.len(), 1..=MAX_REQUEST_SHARDS)?;
    let mut seen = BTreeSet::new();
    for shard in shards {
        if !seen.insert(shard) {
            return Err(Error::invalid(format!("shard {shard} is there twice")));
        }
    }
    Ok(())
}

// A shard, and the index of the first entry that its reader wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerReadFrom"))]
#[serde(deny_unknown_fields)]
pub struct ReadFrom {
    pub shard: u32,

    pub from: u64,
}

// Waits until one of the shards has news.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerReadRequest"))]
#[serde(deny_unknown_fields)]
pub struct ReadRequest {
    pub shards: Vec<ReadFrom>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub wait_ms: u64,

    // The most entries of all the shards together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

impl ReadRequest {
    pub fn check(&self) -> Result<()> {
        check_shards(self.shards.iter().map(|wanted| wanted.shard))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerTailRequest"))]
#[serde(deny_unknown_fields)]
pub struct TailRequest {
    pub shards: Vec<u32>,
}

impl TailRequest {
    pub fn check(&self) -> Result<()> {
        check_shards(self.shards.iter().copied())
    }
}

// Why one shard of a request didn't answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardFailure"))]
#[serde(deny_unknown_fields)]
pub struct ShardFailure {
    pub failure: Category,

    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ReadOutcome {
    Page(PageHeader),

    Failure(ShardFailure),
}

// What a read says of a shard that has news or didn't answer. The entries of the
// pages follow as frames, in the same order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardRead"))]
pub struct ShardRead {
    pub shard: u32,

    #[serde(flatten)]
    pub outcome: ReadOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TailOutcome {
    Tail(Box<Tail>),

    Failure(ShardFailure),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardTail"))]
pub struct ShardTail {
    pub shard: u32,

    #[serde(flatten)]
    pub outcome: TailOutcome,
}

// One entry of a request that appends many, to one shard or several. Its bytes
// are in `data` as text or in `data_base64`, or they follow as a frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerAppendTo"))]
#[serde(deny_unknown_fields)]
pub struct AppendTo {
    #[serde(default)]
    pub shard: u32,

    // A new one when it is left out, and then nobody can ask again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_next: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_base64: Option<String>,
}

pub fn check_appends(count: usize) -> Result<()> {
    Ok(range::check("appends", count, 1..=MAX_PAGE_ENTRIES)?)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AppendOutcome {
    Appended(Appended),

    Failed(Box<WriteFailure>),

    // Nothing was written, since the entry at position `after`, for the same
    // shard, wasn't.
    Skipped { after: usize },
}

// What came of one entry of a request that appends many, by its position there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardAppend"))]
pub struct ShardAppend {
    pub append: usize,

    pub shard: u32,

    #[serde(flatten)]
    pub outcome: AppendOutcome,
}
