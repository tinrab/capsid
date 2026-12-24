use std::{num::NonZeroU64, time::Instant};

use capsid_cluster_registry::Registry;
use capsid_core::units::{KIB, bytes_usize};
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_model::{AgentTag, NodeId, WorkloadId, load::Reporter, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{Transaction, params};
use serde::{Deserialize, Serialize};

use crate::routes::{PROXY_ROUTE_BY_NODE, load, save};

const PROXY_REVOKED: &str =
    "SELECT revoked_at IS NOT NULL FROM nodes WHERE id = ?1 AND role = 'proxy'";

const REVOKE_PROXY: &str = "UPDATE nodes SET revoked_at = COALESCE(revoked_at, ?2)
    WHERE id = ?1 AND role = 'proxy'";

const FENCE_BY_NODE: &str = "SELECT request, receipt FROM proxy_fences WHERE node = ?1";

const INSERT_FENCE: &str = "INSERT INTO proxy_fences (node, request, receipt) VALUES (?1, ?2, ?3)";

const MAX_EVIDENCE_BYTES: usize = bytes_usize(KIB);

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
    records::value(tx, PROXY_REVOKED, [node])?
        .ok_or_else(|| Error::not_found("enrolled proxy node was not found"))
}

fn receipt(tx: &Transaction<'_>, node: NodeId) -> Result<Option<(ContentDigest, FenceReceipt)>> {
    let row: Option<(ContentDigest, String)> =
        records::row(tx, FENCE_BY_NODE, [node], |r| Ok((r.get(0)?, r.get(1)?)))?;
    row.map(|(request, value)| Ok((request, records::decode(&value)?)))
        .transpose()
}

fn record_sha(tx: &Transaction<'_>, node: NodeId) -> Result<ContentDigest> {
    let value: Option<String> = records::value(tx, PROXY_ROUTE_BY_NODE, [node])?;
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
    records::execute(&tx, REVOKE_PROXY, params![node, UnixMillis::now()])?;
    save(&tx, node, &record)?;
    records::execute(
        &tx,
        INSERT_FENCE,
        params![node, request_sha, records::encode(&receipt)?],
    )?;
    tx.commit()?;
    commits
        .loads()
        .forget(receipt.workload, Reporter::Proxy { node });
    Ok(receipt)
}
