use std::num::NonZeroU64;

use capsid_model::{AgentTag, NodeId, WorkloadId, time::UnixMillis};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use super::{Registry, digest, load};
use crate::error::{Error, Result};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ownership {
    pub(crate) node: NodeId,

    pub(crate) workload: WorkloadId,

    pub(crate) agent: AgentTag,

    pub(crate) sequence: NonZeroU64,

    pub(crate) controller_epoch: NonZeroU64,

    pub(crate) closed: bool,

    pub(crate) revoked: bool,

    pub(crate) sha256: String,

    pub(crate) fence: Option<FenceReceipt>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceRequest {
    pub expected_sha256: String,

    pub evidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceReceipt {
    pub(crate) node: NodeId,

    pub(crate) workload: WorkloadId,

    pub(crate) agent: AgentTag,

    pub(crate) expected_sha256: String,

    pub(crate) evidence: String,

    pub(crate) fenced_at: UnixMillis,
}

fn proxy(tx: &Transaction<'_>, node: NodeId) -> Result<bool> {
    let revoked = tx
        .query_row(
            "SELECT revoked FROM nodes WHERE id=?1 AND role='proxy'",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    revoked.ok_or_else(|| Error::not_found("enrolled proxy node was not found"))
}

fn receipt(tx: &Transaction<'_>, node: NodeId) -> Result<Option<(String, FenceReceipt)>> {
    let row: Option<(String, String)> = tx
        .query_row(
            "SELECT request,receipt FROM proxy_fences WHERE node=?1",
            [node.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(request, value)| Ok((request, serde_json::from_str(&value)?)))
        .transpose()
}

fn record_sha(tx: &Transaction<'_>, node: NodeId) -> Result<String> {
    let value: Option<String> = tx
        .query_row(
            "SELECT record FROM proxy_routes WHERE node=?1",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    value
        .map(|v| digest(v.as_bytes()))
        .ok_or_else(|| Error::not_found("proxy has no retained route ownership"))
}

pub(crate) fn inspect(registry: &mut Registry, node: NodeId) -> Result<Ownership> {
    let tx = registry.connection.snapshot()?;
    let revoked = proxy(&tx, node)?;
    let sha256 = record_sha(&tx, node)?;
    let record = load(&tx, node)?.ok_or_else(|| Error::internal("proxy ownership disappeared"))?;
    let fence = receipt(&tx, node)?.map(|(_, receipt)| receipt);
    Ok(Ownership {
        node,
        workload: record.workload,
        agent: record.agent,
        sequence: record.sequence,
        controller_epoch: record.epoch,
        closed: record.closed,
        revoked,
        sha256,
        fence,
    })
}

pub(crate) fn fence(
    registry: &mut Registry,
    node: NodeId,
    request: FenceRequest,
) -> Result<FenceReceipt> {
    if request.expected_sha256.len() != 64
        || !request
            .expected_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || request.evidence.trim().is_empty()
        || request.evidence.len() > 1024
        || request.evidence.chars().any(char::is_control)
    {
        return Err(Error::invalid(
            "fencing requires a lowercase SHA-256 ownership digest and 1..=1024 bytes of external fencing evidence without control characters",
        ));
    }

    let request_sha = digest(&serde_json::to_vec(&request)?);
    let tx = registry.connection.write()?;
    proxy(&tx, node)?;
    if let Some((previous, receipt)) = receipt(&tx, node)? {
        if previous != request_sha {
            return Err(Error::conflict(
                "proxy was already fenced by a different request; inspect its retained receipt",
            ));
        }
        return Ok(receipt);
    }

    if record_sha(&tx, node)? != request.expected_sha256 {
        return Err(Error::conflict(
            "proxy ownership changed after inspection; inspect and externally fence its current actor before retrying",
        ));
    }

    let mut record =
        load(&tx, node)?.ok_or_else(|| Error::internal("proxy ownership disappeared"))?;
    if record.closed {
        return Err(Error::conflict(
            "proxy listeners have already been released",
        ));
    }

    let receipt = FenceReceipt {
        node,
        workload: record.workload,
        agent: record.agent,
        expected_sha256: request.expected_sha256,
        evidence: request.evidence,
        fenced_at: UnixMillis::now(),
    };
    record.closed = true;
    tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node.to_string()])?;
    tx.execute(
        "UPDATE proxy_routes SET record=?1 WHERE node=?2",
        params![serde_json::to_string(&record)?, node.to_string()],
    )?;
    tx.execute(
        "INSERT INTO proxy_fences VALUES(?1,?2,?3)",
        params![
            node.to_string(),
            request_sha,
            serde_json::to_string(&receipt)?
        ],
    )?;
    tx.commit()?;
    Ok(receipt)
}
