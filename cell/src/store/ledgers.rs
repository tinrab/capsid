//! Ledger catalogue and entries. Appends are replay-safe by request ID.

use super::*;
use crate::{
    domain::{DesiredState, LedgerId, NodeId},
    ledger::{
        Access, AppendRequest, Appended, Binding, Entry, GuestOperation, GuestReply, GuestRequest,
        Lease, LeaseRequest, LeaseToken, Ledger, MAX_LEASE_MILLIS, MAX_LEDGERS, MAX_READ_BYTES,
        MAX_READ_ENTRIES, Page, Query, Snapshot, SnapshotRequest, Spec, State, Writer,
        validate_bindings, validate_name,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io;
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// Most entries a workload's events ledger keeps; older ones are snapshotted away.
const EVENTS_KEPT: u64 = 1000;

/// The ledger recording workload `name`'s rollouts and replica replacements.
pub(crate) fn events_name(workload: &str) -> String {
    format!("{workload}-events")
}

/// Create the events ledger `name` if it does not exist.
pub(super) fn ensure_events(connection: &Connection, name: &str) -> Result<(), StoreError> {
    validate_name(name).map_err(|error| StoreError::Conflict(error.to_string()))?;
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM ledgers WHERE name=?1)",
        [name],
        |row| row.get(0),
    )?;
    if exists {
        return Ok(());
    }
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM ledgers WHERE name IS NOT NULL",
        [],
        |row| row.get(0),
    )?;
    if count >= MAX_LEDGERS as i64 {
        return Err(StoreError::Busy("ledger catalogue is full"));
    }
    let ledger = Ledger {
        id: LedgerId::new(),
        name: name.to_owned(),
        limits: Default::default(),
        first: 1,
        next: 1,
        bytes: 0,
        state: State::Active,
        lease: None,
    };
    connection.execute(
        "INSERT INTO ledgers(id,name,record) VALUES(?1,?2,?3)",
        params![
            ledger.id.to_string(),
            ledger.name,
            serde_json::to_string(&ledger)?
        ],
    )?;
    Ok(())
}

/// Append `data` to the events ledger `name`, dropping the oldest entries to
/// make room. A removed ledger is skipped: events never block the change that
/// caused them.
pub(super) fn record_event(
    connection: &Connection,
    name: &str,
    data: Value,
    now_millis: u64,
) -> Result<(), StoreError> {
    let mut ledger = match find(connection, name) {
        Ok(ledger) if ledger.state == State::Active => ledger,
        Ok(_) | Err(StoreError::NotFound { .. }) => return Ok(()),
        Err(error) => return Err(error),
    };
    let size = serde_json::to_vec(&data)?.len() as u64;
    let kept = EVENTS_KEPT.min(ledger.limits.entries).max(2);
    if ledger.entries() >= kept || ledger.bytes + size > ledger.limits.bytes {
        // Keep the newest half and record where the dropped events ended.
        let cut = ledger.next - kept / 2;
        let id = ledger.id.to_string();
        let position = i64::try_from(cut).unwrap_or(i64::MAX);
        let released: i64 = connection.query_row(
            "SELECT COALESCE(SUM(bytes),0) FROM ledger_entries WHERE ledger=?1 AND position<?2",
            params![id, position],
            |row| row.get(0),
        )?;
        connection.execute(
            "DELETE FROM ledger_entries WHERE ledger=?1 AND position<?2",
            params![id, position],
        )?;
        let snapshot = Snapshot {
            index: cut - 1,
            writer: Writer::Controller,
            committed_millis: now_millis,
            data: json!({ "kind": "truncated" }),
        };
        connection.execute(
            "INSERT INTO ledger_snapshots(ledger,record) VALUES(?1,?2)
             ON CONFLICT(ledger) DO UPDATE SET record=excluded.record",
            params![id, serde_json::to_string(&snapshot)?],
        )?;
        ledger.first = ledger.first.max(cut);
        ledger.bytes = ledger.bytes.saturating_sub(released as u64);
    }
    let entry = Entry {
        index: ledger.next,
        writer: Writer::Controller,
        request: RequestId::new(),
        committed_millis: now_millis,
        data,
    };
    connection.execute(
        "INSERT INTO ledger_entries(ledger,position,bytes,record) VALUES(?1,?2,?3,?4)",
        params![
            ledger.id.to_string(),
            i64::try_from(entry.index)
                .map_err(|_| StoreError::Busy("ledger index limit reached"))?,
            size as i64,
            serde_json::to_string(&entry)?
        ],
    )?;
    ledger.next += 1;
    ledger.bytes += size;
    save(connection, &ledger)
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS ledgers (
            id TEXT PRIMARY KEY, name TEXT UNIQUE, record TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS ledger_entries (
            ledger TEXT NOT NULL REFERENCES ledgers(id), position INTEGER NOT NULL,
            bytes INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY(ledger, position)
         );
         CREATE TABLE IF NOT EXISTS ledger_snapshots (
            ledger TEXT PRIMARY KEY REFERENCES ledgers(id), record TEXT NOT NULL
         );",
    )?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        spec: Spec,
        ledger: Ledger,
    },
    Remove {
        target: String,
        ledger: Ledger,
    },
    Append {
        ledger: LedgerId,
        writer: Writer,
        input: String,
        index: u64,
    },
    Snapshot {
        ledger: LedgerId,
        writer: Writer,
        input: String,
        snapshot: Snapshot,
    },
}

fn receipt(connection: &Connection, request: RequestId) -> Result<Option<Receipt>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM requests WHERE kind='ledger' AND request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn save_receipt(
    connection: &Connection,
    request: RequestId,
    receipt: &Receipt,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO requests(kind,request,record) VALUES('ledger',?1,?2)",
        params![request.to_string(), serde_json::to_string(receipt)?],
    )?;
    Ok(())
}

fn denied(message: &str) -> StoreError {
    StoreError::Io(io::Error::new(io::ErrorKind::PermissionDenied, message))
}

fn reused() -> StoreError {
    StoreError::Conflict("ledger request ID was already used with different input".into())
}

pub(super) fn find(connection: &Connection, target: &str) -> Result<Ledger, StoreError> {
    connection
        .query_row(
            "SELECT record FROM ledgers WHERE name IS NOT NULL AND (id=?1 OR name=?1)",
            [target],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .unwrap_or_else(|| Err(StoreError::not_found(Resource::Ledger, target)))
}

fn load(connection: &Connection, id: LedgerId) -> Result<Ledger, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM ledgers WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::not_found(Resource::Ledger, id.to_string()))?;
    Ok(serde_json::from_str(&record)?)
}

fn save(connection: &Connection, ledger: &Ledger) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE ledgers SET record=?2 WHERE id=?1",
        params![ledger.id.to_string(), serde_json::to_string(ledger)?],
    )?;
    Ok(())
}

fn input_digest(request: &AppendRequest, data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(request.expected_next.unwrap_or(0).to_be_bytes());
    hasher.update(data);
    format!("{:x}", hasher.finalize())
}

impl ControllerStore {
    /// Allocate a ledger identity and its receipt in one commit.
    pub fn create_ledger(&mut self, request: RequestId, spec: Spec) -> Result<Ledger, StoreError> {
        spec.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Create { spec: old, ledger } if old == spec => Ok(ledger),
                _ => Err(reused()),
            };
        }
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM ledgers WHERE name=?1)",
            [spec.name.as_str()],
            |row| row.get(0),
        )?;
        if exists {
            return Err(StoreError::Conflict("ledger name is already in use".into()));
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM ledgers WHERE name IS NOT NULL",
            [],
            |row| row.get(0),
        )?;
        if count >= MAX_LEDGERS as i64 {
            return Err(StoreError::Busy("ledger catalogue is full"));
        }
        let ledger = Ledger {
            id: LedgerId::new(),
            name: spec.name.clone(),
            limits: spec.limits,
            first: 1,
            next: 1,
            bytes: 0,
            state: State::Active,
            lease: None,
        };
        tx.execute(
            "INSERT INTO ledgers(id,name,record) VALUES(?1,?2,?3)",
            params![
                ledger.id.to_string(),
                ledger.name,
                serde_json::to_string(&ledger)?
            ],
        )?;
        save_receipt(
            &tx,
            request,
            &Receipt::Create {
                spec,
                ledger: ledger.clone(),
            },
        )?;
        tx.commit()?;
        Ok(ledger)
    }

    /// Current ledgers in name order.
    pub fn ledgers(&self) -> Result<Vec<Ledger>, StoreError> {
        let mut query = self
            .connection
            .prepare("SELECT record FROM ledgers WHERE name IS NOT NULL ORDER BY name")?;
        let records = query
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        records
            .iter()
            .map(|record| serde_json::from_str(record).map_err(StoreError::from))
            .collect()
    }

    /// Resolve a current ledger by name or ID.
    pub fn ledger(&self, target: &str) -> Result<Ledger, StoreError> {
        find(&self.connection, target)
    }

    /// Delete entries and release the name. Bound ledgers cannot be removed.
    pub fn remove_ledger(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Ledger, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Remove {
                    target: old,
                    ledger,
                } if old == target => Ok(ledger),
                _ => Err(reused()),
            };
        }
        let mut ledger = find(&tx, target)?;
        if bound(&tx, &ledger)? {
            return Err(StoreError::Conflict(
                "ledger is still bound by a retained sandbox, pending run, or workload".into(),
            ));
        }
        tx.execute(
            "DELETE FROM ledger_entries WHERE ledger=?1",
            [ledger.id.to_string()],
        )?;
        tx.execute(
            "DELETE FROM ledger_snapshots WHERE ledger=?1",
            [ledger.id.to_string()],
        )?;
        ledger.state = State::Removed;
        ledger.first = ledger.next;
        ledger.bytes = 0;
        ledger.lease = None;
        tx.execute(
            "UPDATE ledgers SET name=NULL, record=?2 WHERE id=?1",
            params![ledger.id.to_string(), serde_json::to_string(&ledger)?],
        )?;
        save_receipt(
            &tx,
            request,
            &Receipt::Remove {
                target: target.into(),
                ledger: ledger.clone(),
            },
        )?;
        tx.commit()?;
        Ok(ledger)
    }

    /// Commit one entry. A retried request returns its original index.
    pub fn append_ledger(
        &mut self,
        ledger: LedgerId,
        writer: Writer,
        request: &AppendRequest,
        now_millis: u64,
    ) -> Result<Appended, StoreError> {
        let data = request.encoded()?;
        let input = input_digest(request, &data);
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request.request_id)? {
            return match old {
                Receipt::Append {
                    ledger: old,
                    writer: old_writer,
                    input: old_input,
                    index,
                } if old == ledger && old_writer == writer && old_input == input => {
                    Ok(Appended { ledger, index })
                }
                _ => Err(reused()),
            };
        }
        let mut current = load(&tx, ledger)?;
        if current.state != State::Active {
            return Err(StoreError::not_found(Resource::Ledger, ledger.to_string()));
        }
        check_lease(&current, request.lease, now_millis)?;
        if let Some(expected) = request.expected_next
            && expected != current.next
        {
            return Err(StoreError::Conflict(format!(
                "ledger next index is {}, not {expected}",
                current.next
            )));
        }
        let size = data.len() as u64;
        if current.entries() >= current.limits.entries
            || current.bytes + size > current.limits.bytes
        {
            return Err(StoreError::QuotaExceeded(
                "ledger is full; snapshot and truncate it",
            ));
        }
        let entry = Entry {
            index: current.next,
            writer,
            request: request.request_id,
            committed_millis: now_millis,
            data: request.data.clone(),
        };
        tx.execute(
            "INSERT INTO ledger_entries(ledger,position,bytes,record) VALUES(?1,?2,?3,?4)",
            params![
                ledger.to_string(),
                i64::try_from(entry.index)
                    .map_err(|_| StoreError::Busy("ledger index limit reached"))?,
                data.len() as i64,
                serde_json::to_string(&entry)?
            ],
        )?;
        current.next += 1;
        current.bytes += size;
        save(&tx, &current)?;
        save_receipt(
            &tx,
            request.request_id,
            &Receipt::Append {
                ledger,
                writer,
                input,
                index: entry.index,
            },
        )?;
        tx.commit()?;
        Ok(Appended {
            ledger,
            index: entry.index,
        })
    }

    /// Admit one guest operation from the current running attempt of a sandbox.
    /// `node` is the worker that relayed it, or `None` for the local worker.
    pub fn ledger_guest(
        &mut self,
        node: Option<NodeId>,
        request: &GuestRequest,
        now_millis: u64,
    ) -> Result<GuestReply, StoreError> {
        let instance = self.get(&request.instance.to_string())?;
        if instance.worker != node
            || instance.attempt != request.attempt
            || instance.desired != DesiredState::Running
        {
            return Err(StoreError::Conflict(
                "ledger access does not belong to the current running attempt".into(),
            ));
        }
        let binding = instance
            .spec
            .ledgers
            .iter()
            .find(|binding| binding.ledger == Some(request.ledger))
            .ok_or_else(|| denied("sandbox does not bind this ledger"))?;
        let writer = Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        };
        match &request.operation {
            GuestOperation::Append(append) => {
                if binding.access != Access::Append {
                    return Err(denied("ledger binding is read-only"));
                }
                self.append_ledger(request.ledger, writer, append, now_millis)
                    .map(GuestReply::Appended)
            }
            GuestOperation::Read(query) => self
                .read_ledger(request.ledger, *query)
                .map(GuestReply::Page),
            GuestOperation::Snapshot(snapshot) => {
                if binding.access != Access::Append {
                    return Err(denied("ledger binding is read-only"));
                }
                self.snapshot_ledger(request.ledger, writer, snapshot, now_millis)
                    .map(GuestReply::Snapshot)
            }
            GuestOperation::Lease(lease) => {
                if binding.access != Access::Append {
                    return Err(denied("ledger binding is read-only"));
                }
                self.lease_ledger(request.ledger, writer, *lease, now_millis)
                    .map(GuestReply::Lease)
            }
        }
    }

    /// Store a snapshot covering entries up to `request.index`, then delete them.
    pub fn snapshot_ledger(
        &mut self,
        ledger: LedgerId,
        writer: Writer,
        request: &SnapshotRequest,
        now_millis: u64,
    ) -> Result<Snapshot, StoreError> {
        let data = request.encoded()?;
        let mut hasher = Sha256::new();
        hasher.update(request.index.to_be_bytes());
        hasher.update(&data);
        let input = format!("{:x}", hasher.finalize());
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request.request_id)? {
            return match old {
                Receipt::Snapshot {
                    ledger: old,
                    writer: old_writer,
                    input: old_input,
                    snapshot,
                } if old == ledger && old_writer == writer && old_input == input => Ok(snapshot),
                _ => Err(reused()),
            };
        }
        let mut current = load(&tx, ledger)?;
        if current.state != State::Active {
            return Err(StoreError::not_found(Resource::Ledger, ledger.to_string()));
        }
        check_lease(&current, request.lease, now_millis)?;
        if request.index == 0 || request.index >= current.next {
            return Err(StoreError::Conflict(format!(
                "snapshot index must name a committed entry below {}",
                current.next
            )));
        }
        if snapshot(&tx, ledger)?.is_some_and(|old| request.index < old.index) {
            return Err(StoreError::Conflict(
                "snapshot index is older than the current snapshot".into(),
            ));
        }
        let position = i64::try_from(request.index).unwrap_or(i64::MAX);
        let released: i64 = tx.query_row(
            "SELECT COALESCE(SUM(bytes),0) FROM ledger_entries WHERE ledger=?1 AND position<=?2",
            params![ledger.to_string(), position],
            |row| row.get(0),
        )?;
        tx.execute(
            "DELETE FROM ledger_entries WHERE ledger=?1 AND position<=?2",
            params![ledger.to_string(), position],
        )?;
        let snapshot = Snapshot {
            index: request.index,
            writer,
            committed_millis: now_millis,
            data: request.data.clone(),
        };
        tx.execute(
            "INSERT INTO ledger_snapshots(ledger,record) VALUES(?1,?2)
             ON CONFLICT(ledger) DO UPDATE SET record=excluded.record",
            params![ledger.to_string(), serde_json::to_string(&snapshot)?],
        )?;
        current.first = current.first.max(request.index + 1);
        current.bytes = current.bytes.saturating_sub(released as u64);
        save(&tx, &current)?;
        save_receipt(
            &tx,
            request.request_id,
            &Receipt::Snapshot {
                ledger,
                writer,
                input,
                snapshot: snapshot.clone(),
            },
        )?;
        tx.commit()?;
        Ok(snapshot)
    }

    /// Acquire, renew, or release the ledger's lease for `holder`.
    pub fn lease_ledger(
        &mut self,
        ledger: LedgerId,
        holder: Writer,
        request: LeaseRequest,
        now_millis: u64,
    ) -> Result<Option<Lease>, StoreError> {
        if !request.release && !(1..=MAX_LEASE_MILLIS).contains(&request.ttl_millis) {
            return Err(StoreError::Conflict(
                "lease lifetime must be between 1 ms and 10 minutes".into(),
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut current = load(&tx, ledger)?;
        if current.state != State::Active {
            return Err(StoreError::not_found(Resource::Ledger, ledger.to_string()));
        }
        let held = match current.lease {
            Some(lease) if lease.expires_millis > now_millis && holds(&tx, lease.holder)? => {
                Some(lease)
            }
            _ => None,
        };
        let next = match (held, request.release) {
            (Some(lease), _) if lease.holder != holder => {
                return Err(StoreError::Conflict(
                    "ledger lease is held by another writer".into(),
                ));
            }
            (_, true) => None,
            (held, false) => Some(Lease {
                holder,
                token: held.map_or_else(|| LeaseToken(Uuid::new_v4()), |lease| lease.token),
                expires_millis: now_millis + request.ttl_millis,
            }),
        };
        current.lease = next;
        save(&tx, &current)?;
        tx.commit()?;
        Ok(next)
    }

    /// A bounded page of committed entries starting at `query.from`.
    pub fn read_ledger(&self, ledger: LedgerId, query: Query) -> Result<Page, StoreError> {
        let current = load(&self.connection, ledger)?;
        if current.state != State::Active {
            return Err(StoreError::not_found(Resource::Ledger, ledger.to_string()));
        }
        let mut from = query.from.max(1);
        let mut covered = None;
        if from < current.first {
            covered = Some(snapshot(&self.connection, ledger)?.ok_or_else(|| {
                StoreError::Conflict(format!(
                    "ledger entries before {} were truncated",
                    current.first
                ))
            })?);
            from = current.first;
        }
        let limit = query.limit.clamp(1, MAX_READ_ENTRIES);
        let mut statement = self.connection.prepare(
            "SELECT bytes, record FROM ledger_entries WHERE ledger=?1 AND position>=?2
             ORDER BY position LIMIT ?3",
        )?;
        let rows = statement
            .query_map(
                params![
                    ledger.to_string(),
                    i64::try_from(from).unwrap_or(i64::MAX),
                    limit as i64
                ],
                |row| Ok((row.get::<_, i64>(0)? as usize, row.get::<_, String>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let mut entries = Vec::new();
        let mut bytes = 0;
        for (size, record) in rows {
            if !entries.is_empty() && bytes + size > MAX_READ_BYTES {
                break;
            }
            bytes += size;
            entries.push(serde_json::from_str::<Entry>(&record)?);
        }
        let next = entries
            .last()
            .map_or(from.min(current.next), |entry| entry.index + 1);
        Ok(Page {
            snapshot: covered,
            entries,
            next,
            tail: current.next,
        })
    }
}

fn snapshot(connection: &Connection, ledger: LedgerId) -> Result<Option<Snapshot>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM ledger_snapshots WHERE ledger=?1",
            [ledger.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

/// While a lease is held, writes must present its token. A stale token is
/// rejected even after expiry, so a former holder learns it lost the lease.
fn check_lease(
    ledger: &Ledger,
    token: Option<LeaseToken>,
    now_millis: u64,
) -> Result<(), StoreError> {
    let held = ledger
        .lease
        .filter(|lease| lease.expires_millis > now_millis);
    match (held, token) {
        (Some(lease), Some(token)) if lease.token == token => Ok(()),
        (Some(_), _) => Err(StoreError::Conflict(
            "ledger lease is held by another writer".into(),
        )),
        (None, Some(_)) => Err(StoreError::Conflict("ledger lease expired".into())),
        (None, None) => Ok(()),
    }
}

/// A lease holder that is no longer the current running attempt has lost it.
fn holds(connection: &Connection, holder: Writer) -> Result<bool, StoreError> {
    Ok(match holder {
        Writer::Operator | Writer::Controller => true,
        Writer::Attempt { instance, attempt } => {
            let instance = find_instance(connection, instance)?;
            instance.attempt == attempt && instance.desired == DesiredState::Running
        }
    })
}

/// Pin each binding to its current ledger. An already pinned binding must still
/// name the same active ledger.
pub(super) fn pin(connection: &Connection, bindings: &mut [Binding]) -> Result<(), StoreError> {
    validate_bindings(bindings).map_err(|error| StoreError::Conflict(error.to_string()))?;
    for binding in bindings {
        let ledger = find(connection, &binding.name)?;
        if binding.ledger.is_some_and(|pinned| pinned != ledger.id) {
            return Err(StoreError::Conflict(format!(
                "ledger {} no longer names its pinned ledger",
                binding.name
            )));
        }
        binding.ledger = Some(ledger.id);
    }
    Ok(())
}

/// Reject definitions that name missing ledgers before accepting them.
pub(super) fn check(connection: &Connection, bindings: &[Binding]) -> Result<(), StoreError> {
    pin(connection, &mut bindings.to_vec())
}

/// Whether a retained sandbox, pending run, or current workload revision binds a ledger.
fn bound(connection: &Connection, ledger: &Ledger) -> Result<bool, StoreError> {
    let count: i64 = connection.query_row(
        "SELECT
            (SELECT COUNT(*) FROM instances, json_each(instances.record,'$.spec.ledgers')
              WHERE json_extract(json_each.value,'$.ledger')=?1
                AND json_extract(instances.record,'$.observed.kind')<>'removed')
          + (SELECT COUNT(*) FROM run_intents, json_each(run_intents.record,'$.run.ledgers')
              WHERE json_extract(json_each.value,'$.name')=?2
                AND json_extract(run_intents.record,'$.state.kind')='pending')
          + (SELECT COUNT(*) FROM workload_revisions r JOIN workloads w ON w.id=r.workload,
                json_each(r.record,'$.spec.ledgers')
              WHERE w.name IS NOT NULL AND json_extract(json_each.value,'$.name')=?2)",
        params![ledger.id.to_string(), ledger.name],
        |row| row.get(0),
    )?;
    Ok(count != 0)
}
