use std::{num::NonZeroU64, time::Instant};

use capsid_cluster_registry::Registry;
use capsid_error::{Error, Result};
use capsid_model::{AgentTag, NodeId, WorkloadId, load::Reporter, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::routes::load;

const MAX_EVIDENCE_BYTES: usize = 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ownership {
    pub node: NodeId,

    pub workload: WorkloadId,

    pub agent: AgentTag,

    pub controller_epoch: NonZeroU64,

    pub closed: bool,

    pub revoked: bool,

    // Whether the proxy polled this controller in the last few seconds.
    pub reporting: bool,

    pub sha256: ContentDigest,

    pub fence: Option<FenceReceipt>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceRequest {
    pub expected_sha256: ContentDigest,

    pub evidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceReceipt {
    pub node: NodeId,

    pub workload: WorkloadId,

    pub agent: AgentTag,

    pub expected_sha256: ContentDigest,

    pub evidence: String,

    pub fenced_at: UnixMillis,
}

fn revoked(tx: &Transaction<'_>, node: NodeId) -> Result<bool> {
    let revoked = tx
        .query_row(
            "SELECT revoked FROM nodes WHERE id=?1 AND role='proxy'",
            [node],
            |r| r.get(0),
        )
        .optional()?;
    revoked.ok_or_else(|| Error::not_found("enrolled proxy node was not found"))
}

fn receipt(tx: &Transaction<'_>, node: NodeId) -> Result<Option<(ContentDigest, FenceReceipt)>> {
    let row: Option<(ContentDigest, String)> = tx
        .query_row(
            "SELECT request,receipt FROM proxy_fences WHERE node=?1",
            [node],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(request, value)| Ok((request, serde_json::from_str(&value)?)))
        .transpose()
}

fn record_sha(tx: &Transaction<'_>, node: NodeId) -> Result<ContentDigest> {
    let value: Option<String> = tx
        .query_row(
            "SELECT record FROM proxy_routes WHERE node=?1",
            [node],
            |r| r.get(0),
        )
        .optional()?;
    value
        .map(|v| ContentDigest::of(v.as_bytes()))
        .ok_or_else(|| Error::not_found("proxy has no retained route ownership"))
}

fn reporting(registry: &Registry, node: NodeId, workload: WorkloadId, now: Instant) -> bool {
    let commits = registry.connection.commits();
    let reports = commits.loads().of(workload);
    reports
        .get(&Reporter::Proxy { node })
        .is_some_and(|received| received.fresh(now))
}

pub fn inspect(registry: &mut Registry, node: NodeId) -> Result<Ownership> {
    let tx = registry.connection.snapshot()?;
    let revoked = revoked(&tx, node)?;
    let sha256 = record_sha(&tx, node)?;
    let record = load(&tx, node)?.ok_or_else(|| Error::internal("proxy ownership disappeared"))?;
    let fence = receipt(&tx, node)?.map(|(_, receipt)| receipt);
    Ok(Ownership {
        node,
        workload: record.workload,
        agent: record.agent,
        controller_epoch: record.epoch,
        closed: record.closed,
        revoked,
        reporting: reporting(registry, node, record.workload, Instant::now()),
        sha256,
        fence,
    })
}

pub fn fence(
    registry: &mut Registry,
    node: NodeId,
    request: FenceRequest,
    now: Instant,
) -> Result<FenceReceipt> {
    if request.evidence.trim().is_empty()
        || request.evidence.len() > MAX_EVIDENCE_BYTES
        || request.evidence.chars().any(char::is_control)
    {
        return Err(Error::invalid(format!(
            "fencing requires 1..={MAX_EVIDENCE_BYTES} bytes of external fencing evidence without control characters"
        )));
    }

    let request_sha = ContentDigest::of(&serde_json::to_vec(&request)?);
    let owned = load(&registry.connection, node)?.map(|record| record.workload);
    let commits = registry.connection.commits();
    let alive = owned.is_some_and(|workload| reporting(registry, node, workload, now));
    let tx = registry.connection.write()?;
    revoked(&tx, node)?;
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

    if alive {
        return Err(Error::conflict(
            "the proxy still reports to this controller; stop its host before fencing it",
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
    tx.execute(
        "UPDATE nodes SET revoked=1 WHERE id=?1 AND role='proxy'",
        [node],
    )?;
    tx.execute(
        "UPDATE proxy_routes SET record=?1 WHERE node=?2",
        params![serde_json::to_string(&record)?, node],
    )?;
    tx.execute(
        "INSERT INTO proxy_fences VALUES(?1,?2,?3)",
        params![node, request_sha, serde_json::to_string(&receipt)?],
    )?;
    tx.commit()?;
    commits
        .loads()
        .forget(receipt.workload, Reporter::Proxy { node });
    Ok(receipt)
}
