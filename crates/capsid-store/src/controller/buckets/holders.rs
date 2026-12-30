// Where the blobs of buckets are: on up to `HOLDERS` workers each. The leader
// picks a write's holders from the workers it last saw live, and records them
// once a majority of them hold the blob. A blob whose holders fall short gets a
// new one, which copies it from the others; a holder that is gone or draining
// doesn't count, and is forgotten once enough others hold the blob; and the
// rows of a blob that no object names go, so its holders delete their copies.

use std::collections::{BTreeMap, BTreeSet};

use capsid_core::len_u64;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    NodeId, ProjectId,
    bucket::{BLOB_GONE_MS, BlobCopy, CHECK_HOURS, HOLDERS, HeldBlob, NO_HOLDERS},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::{ControllerStore, WorkerContact, drain, failure, leaving};

const LIST_WORKERS: &str = "SELECT node, takes FROM blob_workers ORDER BY node";

const LIST_TAKERS: &str = "SELECT node FROM blob_workers WHERE takes = 1 ORDER BY node";

const DELETE_WORKERS: &str = "DELETE FROM blob_workers";

const INSERT_WORKER: &str = "INSERT INTO blob_workers (node, takes) VALUES (?1, ?2)";

const LIST_HOLDERS: &str = "
    SELECT node FROM blob_holders
    WHERE project = ?1 AND digest = ?2 AND held = 1
    ORDER BY node";

const LIST_ASSIGNED_HOLDERS: &str =
    "SELECT node FROM blob_holders WHERE project = ?1 AND digest = ?2";

const PUT_HELD: &str = "
    INSERT INTO blob_holders (project, digest, node, bytes, held) VALUES (?1, ?2, ?3, ?4, 1)
    ON CONFLICT(project, digest, node) DO UPDATE SET held = 1";

const PUT_WANTED: &str = "
    INSERT OR IGNORE INTO blob_holders (project, digest, node, bytes, held)
    VALUES (?1, ?2, ?3, ?4, 0)";

const MARK_HELD: &str =
    "UPDATE blob_holders SET held = 1 WHERE project = ?1 AND digest = ?2 AND node = ?3";

// The copies that `?1` is to make of blobs that can be read now.
const LIST_WANTED_COPIES: &str = "
    SELECT project, digest, bytes FROM blob_holders wanted
    WHERE node = ?1 AND held = 0 AND EXISTS (
        SELECT 1 FROM blob_holders source
        JOIN blob_workers w ON w.node = source.node
        WHERE source.project = wanted.project AND source.digest = wanted.digest
            AND source.held = 1)
    ORDER BY project, digest
    LIMIT ?2";

const KEEPS: &str = "
    SELECT EXISTS(SELECT 1 FROM blob_holders WHERE project = ?1 AND digest = ?2 AND node = ?3)";

const DELETE_UNNAMED: &str = "
    DELETE FROM blob_holders
    WHERE NOT EXISTS (
        SELECT 1 FROM bucket_objects o
        WHERE o.project = blob_holders.project AND o.digest = blob_holders.digest)";

const DELETE_HOLDER: &str =
    "DELETE FROM blob_holders WHERE project = ?1 AND digest = ?2 AND node = ?3";

// What `?1` should hold with a digest from `?2` to `?3`, after the blob `?4` of
// the project `?5`.
const PAGE_HELD: &str = "
    SELECT project, digest FROM blob_holders
    WHERE node = ?1 AND held = 1 AND digest BETWEEN ?2 AND ?3
        AND (digest, project) > (?4, ?5)
    ORDER BY digest, project
    LIMIT ?6";

// Those that `?1` holds and no other worker that wasn't forgotten.
const COUNT_HELD_ALONE: &str = "
    SELECT COUNT(*) FROM blob_holders h
    WHERE h.node = ?1 AND h.held = 1 AND NOT EXISTS (
        SELECT 1 FROM blob_holders o
        WHERE o.project = h.project AND o.digest = h.digest AND o.held = 1 AND o.node <> ?1
            AND o.node NOT IN (SELECT node FROM lost_workers))";

const HELD_ON: &str = "
    SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM blob_holders WHERE node = ?1 AND held = 1";

// Blobs that can be read now, with fewer than `?2` rows on the workers `?1`, a
// JSON list.
const LIST_SHORT_BLOBS: &str = "
    SELECT project, digest, MAX(bytes) FROM blob_holders
    GROUP BY project, digest
    HAVING SUM(node IN (SELECT value FROM json_each(?1))) < ?2
        AND SUM(held = 1 AND node IN (SELECT node FROM blob_workers)) > 0
    LIMIT ?3";

// Blobs that `?2` of the workers `?1` hold, with rows on others.
const LIST_SETTLED_BLOBS: &str = "
    SELECT project, digest FROM blob_holders
    GROUP BY project, digest
    HAVING SUM(held = 1 AND node IN (SELECT value FROM json_each(?1))) >= ?2
        AND SUM(node NOT IN (SELECT value FROM json_each(?1))) > 0
    LIMIT ?3";

const DELETE_OTHER_HOLDERS: &str = "
    DELETE FROM blob_holders
    WHERE project = ?1 AND digest = ?2 AND node NOT IN (SELECT value FROM json_each(?3))";

// Every blob, with one of the objects that have it.
const LIST_NAMED_BLOBS: &str = "
    SELECT o.project, o.digest, o.bytes, b.name, MIN(o.object_key)
    FROM bucket_objects o JOIN buckets b ON b.id = o.bucket
    GROUP BY o.project, o.digest";

// Those that only workers have which were forgotten, or none.
const LIST_LOST_BLOBS: &str = "
    SELECT DISTINCT project, digest, bytes FROM bucket_objects o
    WHERE NOT EXISTS (
        SELECT 1 FROM blob_holders h
        WHERE h.project = o.project AND h.digest = o.digest AND h.held = 1
            AND h.node NOT IN (SELECT node FROM lost_workers))";

// The most copies one worker's routes carry, and the most blobs one pass
// repairs or settles.
const BATCH: u32 = 64;

// The most copies that one answer names for a worker to check.
const PAGE_CHECKED: u32 = 1_000;

// The first and the last digest that a worker checks in the hour `share` of
// `CHECK_HOURS`: an equal part of what their first two bytes can be.
fn digests_of(share: u32) -> (ContentDigest, ContentDigest) {
    let start = |share: u32| share * (u32::from(u16::MAX) + 1) / CHECK_HOURS;
    let digest = |first: u32, rest: u8| {
        let mut bytes = [rest; _];
        bytes[..2].copy_from_slice(&first.to_be_bytes()[2..]);
        ContentDigest::from_bytes(bytes)
    };
    (
        digest(start(share), 0),
        digest(start(share + 1) - 1, u8::MAX),
    )
}

// The workers whose copies can be read, and whether each takes new blobs.
fn workers(connection: &Connection) -> Result<BTreeMap<NodeId, bool>> {
    Ok(records::rows(connection, LIST_WORKERS, [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?
    .into_iter()
    .collect())
}

fn takers(connection: &Connection) -> Result<Vec<NodeId>> {
    records::values(connection, LIST_TAKERS, [])
}

// How many blobs are on `node`, with their bytes, and whether another worker
// could take them.
pub(crate) fn left_on(connection: &Connection, node: NodeId) -> Result<(u64, u64, bool)> {
    let (blobs, bytes) = records::one_row(connection, HELD_ON, [node], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    let movable = takers(connection)?.iter().any(|taker| *taker != node);
    Ok((blobs, bytes, movable))
}

// The order in which workers take a new blob: by a hash of each with `seed`,
// so the same blob goes to the same workers while they stay.
fn ranked(seed: &str, workers: &[NodeId]) -> Vec<NodeId> {
    let mut ranked: Vec<(String, NodeId)> = workers
        .iter()
        .map(|node| {
            let score = ContentDigest::of(format!("{seed}/{node}").as_bytes());
            (score.hex().to_owned(), *node)
        })
        .collect();
    ranked.sort();
    ranked.into_iter().map(|(_, node)| node).collect()
}

fn held_by(
    connection: &Connection,
    project: ProjectId,
    digest: &ContentDigest,
) -> Result<Vec<NodeId>> {
    records::values(connection, LIST_HOLDERS, params![project, digest])
}

// Records that `holders` hold a blob, as a write commits it.
pub(crate) fn record(
    connection: &Connection,
    project: ProjectId,
    digest: &ContentDigest,
    bytes: u64,
    holders: &[NodeId],
) -> Result<()> {
    for node in holders {
        records::execute(connection, PUT_HELD, params![project, digest, node, bytes])?;
    }
    Ok(())
}

// A blob that an object names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedBlob {
    pub blob: HeldBlob,

    pub bytes: u64,

    // One of its objects, as `BUCKET/KEY`.
    pub object: String,
}

fn json(nodes: &[NodeId]) -> Result<String> {
    Ok(serde_json::to_string(nodes)?)
}

pub(crate) fn held_alone(connection: &Connection, node: NodeId) -> Result<u64> {
    records::count(connection, COUNT_HELD_ALONE, [node])
}

impl ControllerStore {
    // The workers a write sends a blob to, the first of which takes its
    // bytes: those that already hold the blob, then others by a hash of it,
    // with the writer's own worker first for a new upload. Those past the
    // first `HOLDERS` are next in line, as `most` allows.
    pub fn blob_holders(
        &self,
        project: ProjectId,
        digest: Option<&ContentDigest>,
        writer: Option<NodeId>,
        most: usize,
    ) -> Result<Vec<NodeId>> {
        let takers = takers(&self.connection)?;
        if takers.is_empty() {
            return Err(StoreError::busy(NO_HOLDERS));
        }

        let mut holders = Vec::new();
        let seed = if let Some(digest) = digest {
            for node in held_by(&self.connection, project, digest)? {
                if takers.contains(&node) {
                    holders.push(node);
                }
            }
            format!("{project}/{digest}")
        } else {
            if let Some(writer) = writer.filter(|writer| takers.contains(writer)) {
                holders.push(writer);
            }
            Uuid::new_v4().to_string()
        };
        for node in ranked(&seed, &takers) {
            if holders.len() >= most {
                break;
            }

            if !holders.contains(&node) {
                holders.push(node);
            }
        }
        Ok(holders)
    }

    // The workers that hold a blob, the live ones first, for a read.
    pub fn blob_sources(&self, project: ProjectId, digest: &ContentDigest) -> Result<Vec<NodeId>> {
        let live = workers(&self.connection)?;
        let mut held = held_by(&self.connection, project, digest)?;
        held.sort_by_key(|node| !live.contains_key(node));
        Ok(held)
    }

    // The workers from which a blob can be read now.
    pub fn live_blob_holders(&self, blob: &HeldBlob) -> Result<Vec<NodeId>> {
        let live = workers(&self.connection)?;
        let mut held = held_by(&self.connection, blob.project, &blob.digest)?;
        held.retain(|node| live.contains_key(node));
        Ok(held)
    }

    // The blobs that the leader asks `node` to copy, with where from.
    pub fn blob_copies(&self, node: NodeId) -> Result<Vec<BlobCopy>> {
        let wanted: Vec<(ProjectId, ContentDigest, u64)> = records::rows(
            &self.connection,
            LIST_WANTED_COPIES,
            params![node, BATCH],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        wanted
            .into_iter()
            .map(|(project, digest, bytes)| {
                let sources = self.blob_sources(project, &digest)?;
                Ok(BlobCopy {
                    project,
                    digest,
                    bytes,
                    sources,
                })
            })
            .collect()
    }

    // What the objects of all buckets name, each blob once.
    pub fn named_blobs(&self) -> Result<Vec<NamedBlob>> {
        records::rows(&self.connection, LIST_NAMED_BLOBS, [], |row| {
            let (bucket, key): (String, String) = (row.get(3)?, row.get(4)?);
            Ok(NamedBlob {
                blob: HeldBlob {
                    project: row.get(0)?,
                    digest: row.get(1)?,
                },
                bytes: row.get(2)?,
                object: format!("{bucket}/{key}"),
            })
        })
    }

    // The blobs that no worker will bring back, with their bytes.
    pub fn lost_blobs(&self) -> Result<Vec<(HeldBlob, u64)>> {
        records::rows(&self.connection, LIST_LOST_BLOBS, [], |row| {
            let blob = HeldBlob {
                project: row.get(0)?,
                digest: row.get(1)?,
            };
            Ok((blob, row.get(2)?))
        })
    }

    // Records that `node` got a blob from a backup. The others get theirs from it.
    pub fn blob_restored(&mut self, node: NodeId, blob: &HeldBlob, bytes: u64) -> Result<()> {
        let tx = self.connection.write()?;
        record(&tx, blob.project, &blob.digest, bytes, &[node])?;
        tx.commit()
    }

    // Records the copies that `node` finished.
    pub fn blobs_copied(&mut self, node: NodeId, copied: &[HeldBlob]) -> Result<()> {
        if copied.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for blob in copied {
            // The object may have gone while its blob was copied.
            records::execute(&tx, MARK_HELD, params![blob.project, blob.digest, node])?;
        }

        tx.commit()
    }

    // Which of the blobs on `node` it keeps; it deletes the others.
    pub fn blobs_kept(&self, node: NodeId, blobs: &[HeldBlob]) -> Result<Vec<bool>> {
        if self.held_since()?.is_some() {
            return Ok(vec![true; blobs.len()]);
        }

        blobs
            .iter()
            .map(|blob| {
                records::exists(
                    &self.connection,
                    KEEPS,
                    params![blob.project, blob.digest, node],
                )
            })
            .collect()
    }

    // What `node` should hold of the share of blobs that it checks in the hour
    // `share` of `CHECK_HOURS`, a page after `after`.
    pub fn blobs_to_check(
        &self,
        node: NodeId,
        share: u32,
        after: Option<&HeldBlob>,
    ) -> Result<Vec<HeldBlob>> {
        let (first, last) = digests_of(share % CHECK_HOURS);
        let (digest, project) = after.map_or_else(Default::default, |blob| {
            (blob.digest.to_string(), blob.project.to_string())
        });
        records::rows(
            &self.connection,
            PAGE_HELD,
            params![node, first, last, digest, project, PAGE_CHECKED],
            |row| {
                Ok(HeldBlob {
                    project: row.get(0)?,
                    digest: row.get(1)?,
                })
            },
        )
    }

    // Forgets copies that `node` found missing or damaged, and answers for
    // each whether another worker holds the blob, which the next pass copies.
    pub fn blobs_lost(&mut self, node: NodeId, lost: &[HeldBlob]) -> Result<Vec<bool>> {
        let tx = self.connection.write()?;
        let mut others = Vec::new();
        for blob in lost {
            records::execute(&tx, DELETE_HOLDER, params![blob.project, blob.digest, node])?;
            others.push(!held_by(&tx, blob.project, &blob.digest)?.is_empty());
        }

        tx.commit()?;
        Ok(others)
    }

    // Follows the workers: those that take new blobs, the blobs that need
    // another holder, the holders that are gone, and the blobs no object
    // names any more.
    pub fn place_blobs(&mut self, contacts: &[WorkerContact]) -> Result<()> {
        // A worker that others can't reach holds blobs only on a host where
        // no worker can be reached, such as a single one.
        let reachable = contacts.iter().any(|contact| contact.ingress);
        let tx = self.connection.write()?;
        let mut live = BTreeMap::new();
        // The holders that count, which a drain doesn't empty.
        let mut lasting = Vec::new();
        for contact in contacts {
            if contact.silent_ms >= BLOB_GONE_MS
                || reachable && !contact.ingress
                || failure::lost(&tx, contact.node)?
            {
                continue;
            }

            let lasts = drain::draining(&tx, contact.node)?.is_none();
            if lasts {
                lasting.push(contact.node);
            }

            let stays = leaving::get(&tx, contact.node)?.is_none();
            live.insert(contact.node, lasts && stays && contact.online);
        }

        let target = len_u64(HOLDERS.min(lasting.len()));
        let lasting_json = json(&lasting)?;
        if workers(&tx)? != live {
            records::execute(&tx, DELETE_WORKERS, [])?;
            for (node, takes) in &live {
                records::execute(&tx, INSERT_WORKER, params![node, takes])?;
            }
        }

        records::execute(&tx, DELETE_UNNAMED, [])?;
        // With no such worker, nothing is copied and no holder forgotten.
        if lasting.is_empty() {
            return tx.commit();
        }

        let short: Vec<(ProjectId, ContentDigest, u64)> = records::rows(
            &tx,
            LIST_SHORT_BLOBS,
            params![lasting_json, target, BATCH],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let takers = takers(&tx)?;
        for (project, digest, bytes) in short {
            let rows: BTreeSet<NodeId> =
                records::values(&tx, LIST_ASSIGNED_HOLDERS, params![project, digest])?
                    .into_iter()
                    .collect();
            let mut placed = rows.iter().filter(|node| lasting.contains(node)).count();
            for node in ranked(&format!("{project}/{digest}"), &takers) {
                if placed >= HOLDERS {
                    break;
                }

                if !rows.contains(&node) {
                    records::execute(&tx, PUT_WANTED, params![project, digest, node, bytes])?;
                    placed += 1;
                }
            }
        }

        let settled: Vec<(ProjectId, ContentDigest)> = records::rows(
            &tx,
            LIST_SETTLED_BLOBS,
            params![lasting_json, target, BATCH],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        for (project, digest) in settled {
            records::execute(
                &tx,
                DELETE_OTHER_HOLDERS,
                params![project, digest, lasting_json],
            )?;
        }

        tx.commit()
    }
}
