use capsid_core::len_u64;
use capsid_database::{Result, records};
use capsid_model::{EgressId, ProjectId, time::UnixMillis};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, access,
        bindings::{self, Bound},
        buckets::deletions,
        ledgers,
        volumes::keys as volume_keys,
    },
    receipts,
};

// How long a record stays after its removal finished, so that a client
// retrying a request, following a removal, or reading the logs of a finished
// run still finds it. It matches request receipts: after it, the request IDs
// that made and removed the record are new again.
pub(crate) const REMOVED_RETENTION_MS: u64 = receipts::RETENTION_MS;

// The most records of each kind one pass deletes, so that no pass holds the
// controller database for long after a large removal.
const REAP_BATCH: u32 = 64;

// The newest revisions a live workload keeps to roll back to.
const REVISIONS_KEPT: u32 = 16;

// Marks when each record's removal finished. The reaper sees a removal within
// one pass of it, so the time is that close.
const STAMPS: [&str; 19] = [
    "UPDATE instances SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE workloads SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE volumes SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE checkpoints SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'deleted'",
    "UPDATE workspaces SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE sandbox_pools SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    "UPDATE functions SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    "UPDATE durables SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE durable_classes SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE scripts SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE job_groups SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    "UPDATE ledgers SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    "UPDATE ledger_shards SET removed_at = ?1 WHERE removed_at IS NULL AND state = 'removed'",
    "UPDATE private_networks SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    "UPDATE egress_catalog SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    // A run keeps its name only while it is pending.
    "UPDATE run_intents SET removed_at = ?1 WHERE removed_at IS NULL AND name IS NULL",
    "UPDATE forks SET removed_at = ?1 WHERE removed_at IS NULL AND state IN ('started', 'failed')",
    "
    UPDATE image_builds SET removed_at = ?1
    WHERE removed_at IS NULL AND state IN ('built', 'failed', 'cancelled')",
    "UPDATE operations SET removed_at = ?1 WHERE removed_at IS NULL AND state <> 'pending'",
];

// The statements that delete one record by its ID: those for the rows that hang
// off it, then the one for its own row.
struct Rows {
    children: &'static [&'static str],

    parent: &'static str,
}

// One kind of record the reaper deletes: the IDs whose retention ended and
// that nothing live refers to.
struct Kind {
    expired: &'static str,

    rows: Rows,
}

// The revisions of live workloads past the newest, but for those that the
// workload's record, a launch, or a job run still names.
const LIST_OLD_REVISIONS: &str = "
    SELECT r.id FROM workload_revisions r
    JOIN workload_records w ON w.id = r.workload
    WHERE w.state <> 'removed'
        AND (SELECT COUNT(*) FROM workload_revisions newer
            WHERE newer.workload = r.workload AND newer.number > r.number) >= ?1
        AND instr(w.record, r.id) = 0
        AND NOT EXISTS (SELECT 1 FROM workload_launches l WHERE l.revision = r.id)
        AND NOT EXISTS (
            SELECT 1 FROM job_runs j
            WHERE j.workload = r.workload AND instr(j.record, r.id) > 0)
    LIMIT ?2";

const REVISION: Rows = Rows {
    children: &["DELETE FROM workload_sources WHERE revision = ?1"],
    parent: "DELETE FROM workload_revisions WHERE id = ?1",
};

const LIST_EXPIRED_EGRESS: &str = "
    SELECT id, project FROM egress_catalog WHERE removed_at <= ?1";

const EGRESS: Rows = Rows {
    children: &["DELETE FROM egress_revisions WHERE id = ?1"],
    parent: "DELETE FROM egress_catalog WHERE id = ?1",
};

// In an order where a record goes before the records it refers to: a durable
// sandbox before its class, a job group before its member workloads, a
// workspace before its storage instance and volume, a checkpoint before its
// source instance.
const KINDS: [Kind; 20] = [
    Kind {
        expired: "SELECT id FROM forks WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM forks WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM image_builds WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM image_builds WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM durables WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM durables WHERE id = ?1",
        },
    },
    Kind {
        expired: "
            SELECT id FROM durable_classes c
            WHERE removed_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM durables d WHERE d.class = c.id)
            LIMIT ?2",
        rows: Rows {
            children: &["DELETE FROM durable_shards WHERE class = ?1"],
            parent: "DELETE FROM durable_classes WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM scripts WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &["DELETE FROM script_versions WHERE script = ?1"],
            parent: "DELETE FROM scripts WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM job_groups WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &["DELETE FROM job_group_members WHERE group_id = ?1"],
            parent: "DELETE FROM job_groups WHERE id = ?1",
        },
    },
    // A removed member leaves its live group, which frees its place in the
    // group's membership; then its workload goes as any other.
    Kind {
        expired: "
            SELECT m.workload FROM job_group_members m
            JOIN workloads w ON w.id = m.workload
            WHERE w.removed_at <= ?1
            LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM job_group_members WHERE workload = ?1",
        },
    },
    Kind {
        expired: "
            SELECT id FROM workloads w
            WHERE removed_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM job_group_members m WHERE m.workload = w.id)
            LIMIT ?2",
        rows: Rows {
            children: &[
                "DELETE FROM autoscale_policies WHERE workload = ?1",
                "DELETE FROM autoscale_queues WHERE workload = ?1",
                "DELETE FROM publication_routes WHERE workload = ?1",
                "DELETE FROM guest_children WHERE workload = ?1",
                "DELETE FROM workload_launches WHERE workload = ?1",
                "DELETE FROM workload_replicas WHERE workload = ?1",
                "DELETE FROM job_runs WHERE workload = ?1",
                "
                DELETE FROM workload_sources
                WHERE revision IN (SELECT id FROM workload_revisions WHERE workload = ?1)",
                "DELETE FROM workload_revisions WHERE workload = ?1",
            ],
            parent: "DELETE FROM workloads WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM sandbox_pools WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[
                "DELETE FROM pool_claims WHERE pool = ?1",
                "DELETE FROM pool_members WHERE pool = ?1",
            ],
            parent: "DELETE FROM sandbox_pools WHERE id = ?1",
        },
    },
    Kind {
        expired: "
            SELECT id FROM functions f
            WHERE removed_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM function_calls c WHERE c.function = f.id)
            LIMIT ?2",
        rows: Rows {
            children: &[
                "DELETE FROM counters WHERE object = ?1",
                "DELETE FROM function_runners WHERE function = ?1",
                "DELETE FROM function_revisions WHERE function = ?1",
            ],
            parent: "DELETE FROM functions WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM workspaces WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &["DELETE FROM workspace_attachments WHERE workspace = ?1"],
            parent: "DELETE FROM workspaces WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM checkpoints WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[
                "DELETE FROM checkpoint_keys WHERE checkpoint = ?1",
                "DELETE FROM checkpoint_volume_keys WHERE checkpoint = ?1",
            ],
            parent: "DELETE FROM checkpoints WHERE id = ?1",
        },
    },
    // A backup outlives its volume, and finding it needs the volume's row.
    Kind {
        expired: "
            SELECT id FROM volumes v
            WHERE removed_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM volume_backups b WHERE b.volume = v.id)
                AND NOT EXISTS (SELECT 1 FROM workspaces w WHERE w.volume = v.id)
            LIMIT ?2",
        rows: Rows {
            children: &["DELETE FROM workspace_storage_uids WHERE volume = ?1"],
            parent: "DELETE FROM volumes WHERE id = ?1",
        },
    },
    Kind {
        expired: "
            SELECT id FROM instances i
            WHERE removed_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM checkpoints c WHERE c.instance = i.id)
                AND NOT EXISTS (SELECT 1 FROM workspaces w WHERE w.storage = i.id)
                AND NOT EXISTS (SELECT 1 FROM departures d WHERE d.instance = i.id)
                AND NOT EXISTS (
                    SELECT 1 FROM relocations r
                    WHERE r.instance = i.id AND r.state NOT IN ('moved', 'failed'))
            LIMIT ?2",
        rows: Rows {
            children: &[
                "DELETE FROM copy_requests WHERE instance = ?1",
                "DELETE FROM attempt_history WHERE instance = ?1",
                "DELETE FROM completion_logs WHERE instance = ?1",
                "DELETE FROM remote_attempt_logs WHERE instance = ?1",
                "DELETE FROM remote_management WHERE instance = ?1",
                "DELETE FROM relocations WHERE instance = ?1",
                "DELETE FROM workspace_attachments WHERE instance = ?1",
                "DELETE FROM workspace_storage_uids WHERE storage = ?1",
                "DELETE FROM egress_usage WHERE instance = ?1",
                "DELETE FROM operations WHERE instance = ?1",
                "DELETE FROM execution_assignments WHERE instance = ?1",
                // A pool forgets a removed member once its instance is gone.
                "
                DELETE FROM pool_members
                WHERE request = (SELECT creation_request FROM instances WHERE id = ?1)
                    AND json_extract(record, '$.state.kind') = 'removed'",
                // A workload forgets a launch once no replica names it.
                "
                DELETE FROM workload_launches
                WHERE request = (SELECT creation_request FROM instances WHERE id = ?1)
                    AND NOT EXISTS (
                        SELECT 1 FROM workload_replicas r
                        WHERE r.workload = workload_launches.workload
                            AND json_extract(r.record, '$.run_request') = workload_launches.request)",
            ],
            parent: "DELETE FROM instances WHERE id = ?1",
        },
    },
    // A run is the receipt of the instance it made, so it stays while that
    // instance does.
    Kind {
        expired: "
            SELECT request FROM run_intents r
            WHERE removed_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM instances i WHERE i.creation_request = r.request)
            LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM run_intents WHERE request = ?1",
        },
    },
    // An instance names its latest operation, which stays with it.
    Kind {
        expired: "
            SELECT id FROM operations o
            WHERE removed_at <= ?1
                AND NOT EXISTS (
                    SELECT 1 FROM instances i
                    WHERE i.id = o.instance AND json_extract(i.record, '$.operation') = o.id)
            LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM operations WHERE id = ?1",
        },
    },
    // Whoever knows an older version of the ledger's shards gets all of them, and
    // finds out that this one is gone.
    Kind {
        expired: "
            SELECT id FROM ledger_shards WHERE removed_at <= ?1 ORDER BY version LIMIT ?2",
        rows: Rows {
            children: &[
                "
                UPDATE ledgers
                SET record = json_set(ledgers.record, '$.forgotten', s.version)
                FROM ledger_shards s
                WHERE s.id = ?1 AND ledgers.id = s.ledger
                    AND s.version > COALESCE(json_extract(ledgers.record, '$.forgotten'), 0)",
                "DELETE FROM ledger_positions WHERE shard = ?1",
            ],
            parent: "DELETE FROM ledger_shards WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM ledgers WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM ledgers WHERE id = ?1",
        },
    },
    Kind {
        expired: "SELECT id FROM private_networks WHERE removed_at <= ?1 LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM private_networks WHERE id = ?1",
        },
    },
    // Members of a live pool whose run never made an instance. They wait for
    // nothing, so the query leaves out the horizon.
    Kind {
        expired: "
            SELECT request FROM pool_members m
            WHERE json_extract(record, '$.state.kind') = 'removed'
                AND NOT EXISTS (SELECT 1 FROM instances i WHERE i.creation_request = m.request)
                AND NOT EXISTS (SELECT 1 FROM run_intents r WHERE r.request = m.request)
            LIMIT ?2",
        rows: Rows {
            children: &[],
            parent: "DELETE FROM pool_members WHERE request = ?1",
        },
    },
];

impl ControllerStore {
    // Deletes the records whose removal finished more than a retention ago,
    // with the rows that hang off them, and the expired request receipts and
    // relationships. Returns how many records it deleted.
    pub fn reap_removed(&mut self, now: UnixMillis) -> Result<u64> {
        let tx = self.connection.write()?;
        for stamp in STAMPS {
            records::execute(&tx, stamp, [now])?;
        }

        let horizon = now.before(REMOVED_RETENTION_MS);
        let mut reaped = 0;
        let revisions: Vec<String> =
            records::values(&tx, LIST_OLD_REVISIONS, params![REVISIONS_KEPT, REAP_BATCH])?;
        reaped += delete(&tx, &REVISION, &revisions)?;
        for kind in &KINDS {
            let expired: Vec<String> =
                records::values(&tx, kind.expired, params![horizon, REAP_BATCH])?;
            reaped += delete(&tx, &kind.rows, &expired)?;
        }

        reaped += delete(&tx, &EGRESS, &expired_egress(&tx, horizon)?)?;
        reaped += len_u64(records::execute(&tx, volume_keys::DELETE_UNUSED_KEYS, [])?);
        ledgers::sweep_overdue(&tx, now)?;
        deletions::sweep(&tx)?;

        receipts::prune(&tx, now)?;
        access::prune(&tx, now)?;
        tx.commit()?;
        Ok(reaped)
    }
}

// The egress policies without a name that nothing follows any more.
fn expired_egress(connection: &Connection, horizon: UnixMillis) -> Result<Vec<String>> {
    let removed: Vec<(EgressId, ProjectId)> =
        records::rows(connection, LIST_EXPIRED_EGRESS, [horizon], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let mut expired = Vec::new();
    for (id, project) in removed {
        if len_u64(expired.len()) == u64::from(REAP_BATCH) {
            break;
        }

        if bindings::users(connection, project, Bound::Egress(id))?.is_empty() {
            expired.push(id.to_string());
        }
    }
    Ok(expired)
}

fn delete(connection: &Connection, rows: &Rows, ids: &[String]) -> Result<u64> {
    for id in ids {
        for child in rows.children {
            records::execute(connection, child, [id])?;
        }

        records::execute(connection, rows.parent, [id])?;
    }
    Ok(len_u64(ids.len()))
}

#[cfg(test)]
mod tests;
