use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    ControllerStore, Resource, StoreError, find_instance,
    receipts::{self, RequestKind},
    records::{self, Named},
};
use crate::{
    domain::{
        DesiredState, Instance, LedgerId, NAME, RequestId,
        ledger::{Access, Binding},
    },
    ledger::{
        AppendRequest, Appended, Entry, Lease, LeaseRequest, LeaseToken, Ledger, LedgerOperation,
        LedgerReply, MAX_LEASE_MS, MAX_LEDGERS, MAX_READ_BYTES, MAX_READ_ENTRIES, Page, Query,
        Snapshot, SnapshotRequest, Spec, State, Writer,
    },
};

const EVENTS_KEPT: u64 = 1000;

const LIVE_LEDGERS: &str = "SELECT COUNT(*) FROM ledgers WHERE name IS NOT NULL";

const INSERT_ENTRY: &str =
    "INSERT INTO ledger_entries (ledger, position, bytes, record) VALUES (?1, ?2, ?3, ?4)";

const PUT_SNAPSHOT: &str = "
    INSERT INTO ledger_snapshots (ledger, record) VALUES (?1, ?2)
    ON CONFLICT(ledger) DO UPDATE SET record = excluded.record";

const READ_ENTRIES: &str = "
    SELECT bytes, record FROM ledger_entries
    WHERE ledger = ?1 AND position >= ?2
    ORDER BY position
    LIMIT ?3";

const BINDINGS: &str = "
    SELECT
        (SELECT COUNT(*) FROM instances, json_each(instances.record, '$.spec.ledgers')
            WHERE json_extract(json_each.value, '$.ledger') = ?1
                AND json_extract(instances.record, '$.observed.kind') <> 'removed')
        + (SELECT COUNT(*) FROM run_intents, json_each(run_intents.record, '$.run.ledgers')
            WHERE json_extract(json_each.value, '$.name') = ?2
                AND json_extract(run_intents.record, '$.state.kind') = 'pending')
        + (SELECT COUNT(*) FROM workload_revisions r
            JOIN workloads w ON w.id = r.workload,
            json_each(r.record, '$.spec.ledgers')
            WHERE w.name IS NOT NULL AND json_extract(json_each.value, '$.name') = ?2)";

impl Named for Ledger {
    type Id = LedgerId;

    const RESOURCE: Resource = Resource::Ledger;

    const BY_ID: &'static str = "SELECT record FROM ledgers WHERE name IS NOT NULL AND id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM ledgers WHERE name IS NOT NULL AND name = ?1";
}

fn ensure_ledger_capacity(connection: &Connection) -> Result<(), StoreError> {
    records::ensure_capacity(
        connection,
        LIVE_LEDGERS,
        [],
        MAX_LEDGERS as u64,
        StoreError::Busy("ledger catalogue is full"),
    )
}

fn insert(connection: &Connection, ledger: &Ledger) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO ledgers (id, name, record) VALUES (?1, ?2, ?3)",
        params![ledger.id, ledger.name, records::encode(ledger)?],
    )?;
    Ok(())
}

fn released_bytes(
    connection: &Connection,
    sql: &str,
    ledger: LedgerId,
    position: i64,
) -> Result<u64, StoreError> {
    let released: i64 = connection.query_row(sql, params![ledger, position], |row| row.get(0))?;
    Ok(released as u64)
}

pub(crate) fn events_name(workload: &str) -> String {
    format!("{workload}-events")
}

pub(crate) fn ensure_events(connection: &Connection, name: &str) -> Result<(), StoreError> {
    NAME.validate(name)?;
    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM ledgers WHERE name = ?1)",
        [name],
    )? {
        return Ok(());
    }

    ensure_ledger_capacity(connection)?;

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
    insert(connection, &ledger)
}

pub(crate) fn record_event(
    connection: &Connection,
    name: &str,
    data: Value,
    now_ms: u64,
) -> Result<(), StoreError> {
    let mut ledger = match records::find_named::<Ledger>(connection, name) {
        Ok(ledger) if ledger.state == State::Active => ledger,
        Ok(_) | Err(StoreError::NotFound { .. }) => return Ok(()),
        Err(error) => return Err(error),
    };
    let size = serde_json::to_vec(&data)?.len() as u64;
    let kept = EVENTS_KEPT.min(ledger.limits.entries).max(2);
    if ledger.entries() >= kept || ledger.bytes + size > ledger.limits.bytes {
        // Keep the newest half and record where the dropped events ended.
        let cut = ledger.next - kept / 2;
        let position = i64::try_from(cut).unwrap_or(i64::MAX);
        let released = released_bytes(
            connection,
            "SELECT COALESCE(SUM(bytes), 0) FROM ledger_entries WHERE ledger = ?1 AND position < ?2",
            ledger.id,
            position,
        )?;
        connection.execute(
            "DELETE FROM ledger_entries WHERE ledger = ?1 AND position < ?2",
            params![ledger.id, position],
        )?;
        let snapshot = Snapshot {
            index: cut - 1,
            writer: Writer::Controller,
            committed_ms: now_ms,
            data: json!({ "kind": "truncated" }),
        };
        connection.execute(
            PUT_SNAPSHOT,
            params![ledger.id, records::encode(&snapshot)?],
        )?;
        ledger.first = ledger.first.max(cut);
        ledger.bytes = ledger.bytes.saturating_sub(released);
    }

    let entry = Entry {
        index: ledger.next,
        writer: Writer::Controller,
        request: RequestId::new(),
        committed_ms: now_ms,
        data,
    };
    connection.execute(
        INSERT_ENTRY,
        params![
            ledger.id,
            i64::try_from(entry.index)
                .map_err(|_| StoreError::Busy("ledger index limit reached"))?,
            size as i64,
            records::encode(&entry)?
        ],
    )?;
    ledger.next += 1;
    ledger.bytes += size;
    save(connection, &ledger)
}

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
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

fn reused() -> StoreError {
    StoreError::Conflict("ledger request ID was already used with different input".into())
}

fn load(connection: &Connection, id: LedgerId) -> Result<Ledger, StoreError> {
    records::find(
        connection,
        "SELECT record FROM ledgers WHERE id = ?1",
        [id],
        Resource::Ledger,
        id,
    )
}

fn save(connection: &Connection, ledger: &Ledger) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE ledgers SET record = ?2 WHERE id = ?1",
        params![ledger.id, records::encode(ledger)?],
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
    pub fn create_ledger(&mut self, request: RequestId, spec: Spec) -> Result<Ledger, StoreError> {
        spec.validate()?;
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Ledger, request)? {
            return match old {
                Receipt::Create { spec: old, ledger } if old == spec => Ok(ledger),
                _ => Err(reused()),
            };
        }

        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM ledgers WHERE name = ?1)",
            [spec.name.as_str()],
        )? {
            return Err(StoreError::Conflict("ledger name is already in use".into()));
        }

        ensure_ledger_capacity(&tx)?;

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
        insert(&tx, &ledger)?;
        receipts::insert(
            &tx,
            RequestKind::Ledger,
            request,
            &Receipt::Create {
                spec,
                ledger: ledger.clone(),
            },
        )?;
        tx.commit()?;
        Ok(ledger)
    }

    pub fn ledgers(&self) -> Result<Vec<Ledger>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM ledgers WHERE name IS NOT NULL ORDER BY name",
            [],
        )
    }

    pub fn ledger(&self, target: &str) -> Result<Ledger, StoreError> {
        records::find_named(&self.connection, target)
    }

    pub fn remove_ledger(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Ledger, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Ledger, request)? {
            return match old {
                Receipt::Remove {
                    target: old,
                    ledger,
                } if old == target => Ok(ledger),
                _ => Err(reused()),
            };
        }

        let mut ledger: Ledger = records::find_named(&tx, target)?;
        if bound(&tx, &ledger)? {
            return Err(StoreError::Conflict(
                "ledger is still bound by a retained sandbox, pending run, or workload".into(),
            ));
        }

        tx.execute("DELETE FROM ledger_entries WHERE ledger = ?1", [ledger.id])?;
        tx.execute(
            "DELETE FROM ledger_snapshots WHERE ledger = ?1",
            [ledger.id],
        )?;
        ledger.state = State::Removed;
        ledger.first = ledger.next;
        ledger.bytes = 0;
        ledger.lease = None;
        tx.execute(
            "UPDATE ledgers SET name = NULL, record = ?2 WHERE id = ?1",
            params![ledger.id, records::encode(&ledger)?],
        )?;
        receipts::insert(
            &tx,
            RequestKind::Ledger,
            request,
            &Receipt::Remove {
                target: target.into(),
                ledger: ledger.clone(),
            },
        )?;
        tx.commit()?;
        Ok(ledger)
    }

    pub fn append_ledger(
        &mut self,
        ledger: LedgerId,
        writer: Writer,
        request: &AppendRequest,
        now_ms: u64,
    ) -> Result<Appended, StoreError> {
        let data = request.encoded()?;
        let input = input_digest(request, &data);
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Ledger, request.request_id)? {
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

        check_lease(&current, request.lease, now_ms)?;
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
            committed_ms: now_ms,
            data: request.data.clone(),
        };
        tx.execute(
            INSERT_ENTRY,
            params![
                ledger,
                i64::try_from(entry.index)
                    .map_err(|_| StoreError::Busy("ledger index limit reached"))?,
                data.len() as i64,
                records::encode(&entry)?
            ],
        )?;
        current.next += 1;
        current.bytes += size;
        save(&tx, &current)?;
        receipts::insert(
            &tx,
            RequestKind::Ledger,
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

    pub(crate) fn ledger_guest(
        &mut self,
        instance: &Instance,
        ledger: LedgerId,
        operation: &LedgerOperation,
        now_ms: u64,
    ) -> Result<LedgerReply, StoreError> {
        let binding = instance
            .spec
            .ledgers
            .iter()
            .find(|binding| binding.ledger == Some(ledger))
            .ok_or_else(|| StoreError::Denied("sandbox does not bind this ledger".into()))?;
        let writer = Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        };
        match operation {
            LedgerOperation::Append(append) => {
                if binding.access != Access::Append {
                    return Err(StoreError::Denied("ledger binding is read-only".into()));
                }
                self.append_ledger(ledger, writer, append, now_ms)
                    .map(LedgerReply::Appended)
            }
            LedgerOperation::Read { query, .. } => {
                self.read_ledger(ledger, *query).map(LedgerReply::Page)
            }
            LedgerOperation::Snapshot(snapshot) => {
                if binding.access != Access::Append {
                    return Err(StoreError::Denied("ledger binding is read-only".into()));
                }
                self.snapshot_ledger(ledger, writer, snapshot, now_ms)
                    .map(LedgerReply::Snapshot)
            }
            LedgerOperation::Lease(lease) => {
                if binding.access != Access::Append {
                    return Err(StoreError::Denied("ledger binding is read-only".into()));
                }
                self.lease_ledger(ledger, writer, *lease, now_ms)
                    .map(LedgerReply::Lease)
            }
        }
    }

    pub fn snapshot_ledger(
        &mut self,
        ledger: LedgerId,
        writer: Writer,
        request: &SnapshotRequest,
        now_ms: u64,
    ) -> Result<Snapshot, StoreError> {
        let data = request.encoded()?;
        let mut hasher = Sha256::new();
        hasher.update(request.index.to_be_bytes());
        hasher.update(&data);
        let input = format!("{:x}", hasher.finalize());
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Ledger, request.request_id)? {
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

        check_lease(&current, request.lease, now_ms)?;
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
        let released = released_bytes(
            &tx,
            "SELECT COALESCE(SUM(bytes), 0) FROM ledger_entries WHERE ledger = ?1 AND position <= ?2",
            ledger,
            position,
        )?;
        tx.execute(
            "DELETE FROM ledger_entries WHERE ledger = ?1 AND position <= ?2",
            params![ledger, position],
        )?;
        let snapshot = Snapshot {
            index: request.index,
            writer,
            committed_ms: now_ms,
            data: request.data.clone(),
        };
        tx.execute(PUT_SNAPSHOT, params![ledger, records::encode(&snapshot)?])?;
        current.first = current.first.max(request.index + 1);
        current.bytes = current.bytes.saturating_sub(released);
        save(&tx, &current)?;
        receipts::insert(
            &tx,
            RequestKind::Ledger,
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

    pub fn lease_ledger(
        &mut self,
        ledger: LedgerId,
        holder: Writer,
        request: LeaseRequest,
        now_ms: u64,
    ) -> Result<Option<Lease>, StoreError> {
        if !request.release && !(1..=MAX_LEASE_MS).contains(&request.ttl_ms) {
            return Err(StoreError::Conflict(
                "lease lifetime must be between 1 ms and 10 minutes".into(),
            ));
        }

        let tx = self.connection.write()?;
        let mut current = load(&tx, ledger)?;
        if current.state != State::Active {
            return Err(StoreError::not_found(Resource::Ledger, ledger.to_string()));
        }

        let held = match current.lease {
            Some(lease) if lease.expires_ms > now_ms && holds(&tx, lease.holder)? => Some(lease),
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
                expires_ms: now_ms + request.ttl_ms,
            }),
        };
        current.lease = next;
        save(&tx, &current)?;
        tx.commit()?;
        Ok(next)
    }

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
        let mut statement = self.connection.prepare_cached(READ_ENTRIES)?;
        let rows = statement
            .query_map(
                params![
                    ledger,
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
            entries.push(records::decode::<Entry>(&record)?);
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
    records::get(
        connection,
        "SELECT record FROM ledger_snapshots WHERE ledger = ?1",
        [ledger],
    )
}

fn check_lease(ledger: &Ledger, token: Option<LeaseToken>, now_ms: u64) -> Result<(), StoreError> {
    let held = ledger.lease.filter(|lease| lease.expires_ms > now_ms);
    match (held, token) {
        (Some(lease), Some(token)) if lease.token == token => Ok(()),
        (Some(_), _) => Err(StoreError::Conflict(
            "ledger lease is held by another writer".into(),
        )),
        (None, Some(_)) => Err(StoreError::Conflict("ledger lease expired".into())),
        (None, None) => Ok(()),
    }
}

fn holds(connection: &Connection, holder: Writer) -> Result<bool, StoreError> {
    Ok(match holder {
        Writer::Operator | Writer::Controller => true,
        Writer::Attempt { instance, attempt } => {
            let instance = find_instance(connection, instance)?;
            instance.attempt == attempt && instance.desired == DesiredState::Running
        }
    })
}

pub(crate) fn pin(connection: &Connection, bindings: &mut [Binding]) -> Result<(), StoreError> {
    Binding::validate_all(bindings)?;
    for binding in bindings {
        let ledger: Ledger = records::find_named(connection, &binding.name)?;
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

pub(crate) fn check(connection: &Connection, bindings: &[Binding]) -> Result<(), StoreError> {
    pin(connection, &mut bindings.to_vec())
}

fn bound(connection: &Connection, ledger: &Ledger) -> Result<bool, StoreError> {
    Ok(records::count(connection, BINDINGS, params![ledger.id, ledger.name])? != 0)
}

#[cfg(test)]
mod tests;
