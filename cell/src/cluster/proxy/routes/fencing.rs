//! Administrator assertions of an external fence, bound to inspected ownership.

use super::{Registry, conflict, digest, invalid, load, now};
use crate::domain::{AgentTag, NodeId, WorkloadId};
use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{io, num::NonZeroU64};

/// Public snapshot of one proxy's retained listener ownership.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ownership {
    /// Enrolled proxy identity.
    pub node: NodeId,
    /// Service whose listeners are retained.
    pub workload: WorkloadId,
    /// Durable process incarnation that owned these listeners.
    pub agent: AgentTag,
    /// Last accepted route observation sequence.
    pub sequence: NonZeroU64,
    /// Controller generation that accepted the retained observation.
    pub controller_epoch: NonZeroU64,
    /// Whether listener ownership has been released.
    pub closed: bool,
    /// Whether all credentials for this identity are denied.
    pub revoked: bool,
    /// Digest of the exact retained record. Any accepted observation changes it.
    pub sha256: String,
    /// Retained external fencing receipt, if an operator accepted one.
    pub fence: Option<FenceReceipt>,
}

/// Assert that external action has stopped the inspected proxy and its relays.
/// Revocation alone cannot establish this fact. The controller records the
/// operator's evidence, but cannot verify a remote machine's external fence.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceRequest {
    /// Exact ownership digest returned by inspection before external fencing.
    pub expected_sha256: String,
    /// Operator description or reference identifying the external fencing action.
    pub evidence: String,
}

/// Durable receipt for revocation and release committed in one transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceReceipt {
    /// Enrolled proxy identity.
    pub node: NodeId,
    /// Service whose listeners are retained.
    pub workload: WorkloadId,
    /// Durable process incarnation that owned these listeners.
    pub agent: AgentTag,
    /// Exact ownership digest returned by inspection before external fencing.
    pub expected_sha256: String,
    /// Operator description or reference identifying the external fencing action.
    pub evidence: String,
    /// Controller Unix timestamp in seconds when the fence was accepted.
    pub fenced_at: i64,
}

fn proxy(tx: &Transaction<'_>, node: NodeId) -> io::Result<bool> {
    let revoked = tx
        .query_row(
            "SELECT revoked FROM nodes WHERE id=?1 AND role='proxy'",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    revoked
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "enrolled proxy node was not found"))
}

fn receipt(tx: &Transaction<'_>, node: NodeId) -> io::Result<Option<(String, FenceReceipt)>> {
    let row: Option<(String, String)> = tx
        .query_row(
            "SELECT request,receipt FROM proxy_fences WHERE node=?1",
            [node.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(io::Error::other)?;
    row.map(|(request, value)| {
        Ok((
            request,
            serde_json::from_str(&value).map_err(io::Error::other)?,
        ))
    })
    .transpose()
}

fn record_sha(tx: &Transaction<'_>, node: NodeId) -> io::Result<String> {
    let value: Option<String> = tx
        .query_row(
            "SELECT record FROM proxy_routes WHERE node=?1",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    value.map(|v| digest(v.as_bytes())).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "proxy has no retained route ownership",
        )
    })
}

pub(in crate::cluster) fn inspect(
    registry: &mut Registry<'_>,
    node: NodeId,
) -> io::Result<Ownership> {
    let tx = registry
        .connection
        .transaction()
        .map_err(io::Error::other)?;
    let revoked = proxy(&tx, node)?;
    let sha256 = record_sha(&tx, node)?;
    let record = load(&tx, node)?.ok_or_else(|| io::Error::other("proxy ownership disappeared"))?;
    let fence = receipt(&tx, node)?.map(|(_, receipt)| receipt);
    tx.commit().map_err(io::Error::other)?;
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

pub(in crate::cluster) fn fence(
    registry: &mut Registry<'_>,
    node: NodeId,
    request: FenceRequest,
) -> io::Result<FenceReceipt> {
    if request.expected_sha256.len() != 64
        || !request
            .expected_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || request.evidence.trim().is_empty()
        || request.evidence.len() > 1024
        || request.evidence.chars().any(char::is_control)
    {
        return Err(invalid(
            "fencing requires a lowercase SHA-256 ownership digest and 1..=1024 bytes of external fencing evidence without control characters",
        ));
    }
    let request_sha = digest(&serde_json::to_vec(&request).map_err(io::Error::other)?);
    let tx = registry
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(io::Error::other)?;
    proxy(&tx, node)?;
    if let Some((previous, receipt)) = receipt(&tx, node)? {
        if previous != request_sha {
            return Err(conflict(
                "proxy was already fenced by a different request; inspect its retained receipt",
            ));
        }
        return Ok(receipt);
    }
    if record_sha(&tx, node)? != request.expected_sha256 {
        return Err(conflict(
            "proxy ownership changed after inspection; inspect and externally fence its current actor before retrying",
        ));
    }
    let mut record =
        load(&tx, node)?.ok_or_else(|| io::Error::other("proxy ownership disappeared"))?;
    if record.closed {
        return Err(conflict("proxy listeners have already been released"));
    }
    let receipt = FenceReceipt {
        node,
        workload: record.workload,
        agent: record.agent,
        expected_sha256: request.expected_sha256,
        evidence: request.evidence,
        fenced_at: now()?,
    };
    record.closed = true;
    tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node.to_string()])
        .map_err(io::Error::other)?;
    tx.execute(
        "UPDATE proxy_routes SET record=?1 WHERE node=?2",
        params![
            serde_json::to_string(&record).map_err(io::Error::other)?,
            node.to_string()
        ],
    )
    .map_err(io::Error::other)?;
    tx.execute(
        "INSERT INTO proxy_fences VALUES(?1,?2,?3)",
        params![
            node.to_string(),
            request_sha,
            serde_json::to_string(&receipt).map_err(io::Error::other)?
        ],
    )
    .map_err(io::Error::other)?;
    tx.commit().map_err(io::Error::other)?;
    Ok(receipt)
}
