use capsid_authority::Transaction;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, Instance, LeaseToken, LedgerId, NAME, ProjectId, RequestId, Valid,
    ledger::{
        Access, AppendRequest, Appended, Binding, Entry, Lease, LeaseRequest, Ledger,
        LedgerOperation, LedgerReply, MAX_LEASE_MS, MAX_READ_BYTES, MAX_READ_ENTRIES, Page, Query,
        Snapshot, SnapshotRequest, Spec, State, Writer,
    },
    project::Limit,
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, Hasher};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    controller::{ControllerStore, instances::find_instance, projects::quota},
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
};

const EVENTS_KEPT: u64 = 1000;

const NAME_TAKEN: &str = "SELECT EXISTS(SELECT 1 FROM ledgers WHERE name = ?1 AND project = ?2)";

const INSERT: &str = "
    INSERT INTO ledgers (id, name, record, project)
    VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))";

const LOAD: &str = "SELECT record FROM ledgers WHERE id = ?1";

const LIST: &str = "
    SELECT record FROM ledgers
    WHERE name IS NOT NULL
        AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
    ORDER BY name";

const UPDATE_LEDGER: &str = "UPDATE ledgers SET record = ?2 WHERE id = ?1";

const RELEASE_NAME: &str = "UPDATE ledgers SET name = NULL, record = ?2 WHERE id = ?1";

const RELEASED_BEFORE: &str =
    "SELECT COALESCE(SUM(bytes), 0) FROM ledger_entries WHERE ledger = ?1 AND position < ?2";

const DELETE_BEFORE: &str = "DELETE FROM ledger_entries WHERE ledger = ?1 AND position < ?2";

const RELEASED_THROUGH: &str =
    "SELECT COALESCE(SUM(bytes), 0) FROM ledger_entries WHERE ledger = ?1 AND position <= ?2";

const DELETE_THROUGH: &str = "DELETE FROM ledger_entries WHERE ledger = ?1 AND position <= ?2";

const DELETE_ENTRIES: &str = "DELETE FROM ledger_entries WHERE ledger = ?1";

const DELETE_SNAPSHOT: &str = "DELETE FROM ledger_snapshots WHERE ledger = ?1";

const SNAPSHOT: &str = "SELECT record FROM ledger_snapshots WHERE ledger = ?1";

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
                AND instances.state <> 'removed')
        + (SELECT COUNT(*) FROM run_intents, json_each(run_intents.record, '$.run.ledgers')
            WHERE run_intents.project = ?3
                AND json_extract(json_each.value, '$.name') = ?2
                AND json_extract(run_intents.record, '$.state.kind') = 'pending')
        + (SELECT COUNT(*) FROM workload_revisions r
            JOIN workloads w ON w.id = r.workload,
            json_each(r.record, '$.spec.ledgers')
            WHERE w.project = ?3 AND w.name IS NOT NULL
                AND json_extract(json_each.value, '$.name') = ?2)";

impl Named for Ledger {
    type Id = LedgerId;

    const RESOURCE: Resource = Resource::Ledger;

    const BY_ID: &'static str = "
        SELECT record FROM ledgers
        WHERE name IS NOT NULL AND id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM ledgers
        WHERE name IS NOT NULL AND name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

fn insert(connection: &Connection, ledger: &Ledger) -> Result<()> {
    connection.prepare_cached(INSERT)?.execute(params![
        ledger.id,
        ledger.name,
        records::encode(ledger)?
    ])?;
    Ok(())
}

// The SQL position of a ledger index; indexes past the stored range never fit.
fn sql_position(index: u64) -> Result<i64> {
    i64::try_from(index).map_err(|_| StoreError::quota_exceeded("ledger index limit reached"))
}

fn released_bytes(
    connection: &Connection,
    sql: &str,
    ledger: LedgerId,
    position: i64,
) -> Result<u64> {
    let released: i64 = connection
        .prepare_cached(sql)?
        .query_row(params![ledger, position], |row| row.get(0))?;
    records::unsigned(released)
}

pub(crate) fn events_name(workload: &str) -> String {
    format!("{workload}-events")
}

pub(crate) fn ensure_events(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    name: &str,
) -> Result<()> {
    NAME.validate(name)?;
    if records::exists(connection, NAME_TAKEN, params![name, project])? {
        return Ok(());
    }

    quota::admit_record(connection, home, project, Limit::Ledgers)?;

    let ledger = Ledger {
        id: LedgerId::new(),
        project,
        name: name.parse()?,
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
    tx: &Transaction<'_>,
    project: ProjectId,
    name: &str,
    data: Value,
    now: UnixMillis,
) -> Result<()> {
    let mut ledger = match named::find_named::<Ledger>(tx, Scope::Project(project), name) {
        Ok(ledger) if ledger.state == State::Active => ledger,
        Ok(_) | Err(StoreError::NotFound { .. }) => return Ok(()),
        Err(error) => return Err(error),
    };
    let size = serde_json::to_vec(&data)?.len() as u64;
    let kept = EVENTS_KEPT.min(ledger.limits.entries).max(2);
    if ledger.entries() >= kept || ledger.bytes + size > ledger.limits.bytes {
        // Keep the newest half and record where the dropped events ended.
        let cut = ledger.next - kept / 2;
        let position = sql_position(cut)?;
        let released = released_bytes(tx, RELEASED_BEFORE, ledger.id, position)?;
        tx.prepare_cached(DELETE_BEFORE)?
            .execute(params![ledger.id, position])?;
        let snapshot = Snapshot {
            index: cut - 1,
            writer: Writer::Controller,
            committed_ms: now.as_ms(),
            data: json!({ "kind": "truncated" }),
        };
        tx.prepare_cached(PUT_SNAPSHOT)?
            .execute(params![ledger.id, records::encode(&snapshot)?])?;
        ledger.first = ledger.first.max(cut);
        ledger.bytes = ledger.bytes.saturating_sub(released);
    }

    let entry = Entry {
        index: ledger.next,
        writer: Writer::Controller,
        request: RequestId::new(),
        committed_ms: now.as_ms(),
        data,
    };
    tx.prepare_cached(INSERT_ENTRY)?.execute(params![
        ledger.id,
        sql_position(entry.index)?,
        records::signed(size)?,
        records::encode(&entry)?
    ])?;
    tx.ledger_appended(ledger.id);
    ledger.next += 1;
    ledger.bytes += size;
    update_ledger(tx, &ledger)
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
        input: ContentDigest,
        index: u64,
    },
    Snapshot {
        ledger: LedgerId,
        writer: Writer,
        input: ContentDigest,
        snapshot: Snapshot,
    },
}

fn load(connection: &Connection, id: LedgerId) -> Result<Ledger> {
    records::find(connection, LOAD, [id], Resource::Ledger, id)
}

// A removed ledger keeps its record for receipts but is gone for every reader.
fn load_active(connection: &Connection, id: LedgerId) -> Result<Ledger> {
    let ledger = load(connection, id)?;
    if ledger.state != State::Active {
        return Err(StoreError::not_found(Resource::Ledger, id.to_string()));
    }
    Ok(ledger)
}

fn update_ledger(connection: &Connection, ledger: &Ledger) -> Result<()> {
    records::update(
        connection,
        UPDATE_LEDGER,
        params![ledger.id, records::encode(ledger)?],
        Resource::Ledger,
        ledger.id,
    )
}

// What a write request carries, so a replay with other content is refused.
fn input_digest(index: u64, data: &[u8]) -> ContentDigest {
    let mut hasher = Hasher::default();
    hasher.update(&index.to_be_bytes());
    hasher.update(data);
    hasher.digest()
}

impl ControllerStore {
    pub fn create_ledger(&mut self, request: RequestId, spec: Valid<Spec>) -> Result<Ledger> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        if let Some(ledger) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request,
            |old: Receipt| match old {
                Receipt::Create { spec: old, ledger } if old == spec => Some(ledger),
                _ => None,
            },
        )? {
            return Ok(ledger);
        }

        if records::exists(&tx, NAME_TAKEN, params![spec.name.as_str(), project])? {
            return Err(StoreError::conflict("ledger name is already in use"));
        }

        quota::admit_record(&tx, self.home, project, Limit::Ledgers)?;

        let ledger = Ledger {
            id: LedgerId::new(),
            project,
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
            self.scope,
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

    pub fn list_ledgers(&self) -> Result<Vec<Ledger>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn find_ledger(&self, target: impl Into<Target<LedgerId>>) -> Result<Ledger> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn remove_ledger(
        &mut self,
        target: impl Into<Target<LedgerId>>,
        request: RequestId,
    ) -> Result<Ledger> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(ledger) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request,
            |old: Receipt| match old {
                Receipt::Remove {
                    target: old,
                    ledger,
                } if target.to_string() == old => Some(ledger),
                _ => None,
            },
        )? {
            return Ok(ledger);
        }

        let mut ledger: Ledger = named::find_named(&tx, self.scope, &target)?;
        if bound(&tx, &ledger)? {
            return Err(StoreError::conflict(
                "ledger is still bound by a retained sandbox, pending run, or workload",
            ));
        }

        tx.prepare_cached(DELETE_ENTRIES)?.execute([ledger.id])?;
        tx.prepare_cached(DELETE_SNAPSHOT)?.execute([ledger.id])?;
        ledger.state = State::Removed;
        ledger.first = ledger.next;
        ledger.bytes = 0;
        ledger.lease = None;
        records::update(
            &tx,
            RELEASE_NAME,
            params![ledger.id, records::encode(&ledger)?],
            Resource::Ledger,
            ledger.id,
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request,
            &Receipt::Remove {
                target: target.to_string(),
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
        now: UnixMillis,
    ) -> Result<Appended> {
        let data = request.encoded()?;
        let input = input_digest(request.expected_next.unwrap_or(0), &data);
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Append {
                    ledger: old,
                    writer: old_writer,
                    input: old_input,
                    index,
                } if old == ledger && old_writer == writer && old_input == input => Some(index),
                _ => None,
            },
        )?;
        if let Some(index) = replayed {
            return Ok(Appended { ledger, index });
        }

        let mut current = load_active(&tx, ledger)?;
        check_lease(&current, request.lease, now)?;
        if let Some(expected) = request.expected_next
            && expected != current.next
        {
            return Err(StoreError::conflict(format!(
                "ledger next index is {}, not {expected}",
                current.next
            )));
        }

        let size = data.len() as u64;
        if current.entries() >= current.limits.entries
            || current.bytes + size > current.limits.bytes
        {
            return Err(StoreError::quota_exceeded(
                "ledger is full; snapshot and truncate it",
            ));
        }

        let entry = Entry {
            index: current.next,
            writer,
            request: request.request_id,
            committed_ms: now.as_ms(),
            data: request.data.clone(),
        };
        tx.prepare_cached(INSERT_ENTRY)?.execute(params![
            ledger,
            sql_position(entry.index)?,
            records::signed(size)?,
            records::encode(&entry)?
        ])?;
        tx.ledger_appended(ledger);
        current.next += 1;
        current.bytes += size;
        update_ledger(&tx, &current)?;
        receipts::insert(
            &tx,
            self.scope,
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

    pub fn ledger_guest(
        &mut self,
        instance: &Instance,
        ledger: LedgerId,
        operation: &LedgerOperation,
        now: UnixMillis,
    ) -> Result<LedgerReply> {
        let binding = instance
            .spec
            .ledgers
            .iter()
            .find(|binding| binding.ledger == Some(ledger))
            .ok_or_else(|| StoreError::denied("sandbox does not bind this ledger"))?;
        let writer = Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        };
        match operation {
            LedgerOperation::Append(append) => {
                if binding.access != Access::Append {
                    return Err(StoreError::denied("ledger binding is read-only"));
                }
                self.append_ledger(ledger, writer, append, now)
                    .map(LedgerReply::Appended)
            }
            LedgerOperation::Read { query, .. } => {
                self.read_ledger(ledger, *query).map(LedgerReply::Page)
            }
            LedgerOperation::Snapshot(snapshot) => {
                if binding.access != Access::Append {
                    return Err(StoreError::denied("ledger binding is read-only"));
                }
                self.snapshot_ledger(ledger, writer, snapshot, now)
                    .map(LedgerReply::Snapshot)
            }
            LedgerOperation::Lease(lease) => {
                if binding.access != Access::Append {
                    return Err(StoreError::denied("ledger binding is read-only"));
                }
                self.lease_ledger(ledger, writer, *lease, now)
                    .map(LedgerReply::Lease)
            }
        }
    }

    pub fn snapshot_ledger(
        &mut self,
        ledger: LedgerId,
        writer: Writer,
        request: &SnapshotRequest,
        now: UnixMillis,
    ) -> Result<Snapshot> {
        let data = request.encoded()?;
        let input = input_digest(request.index, &data);
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Snapshot {
                    ledger: old,
                    writer: old_writer,
                    input: old_input,
                    snapshot,
                } if old == ledger && old_writer == writer && old_input == input => Some(snapshot),
                _ => None,
            },
        )?;
        if let Some(snapshot) = replayed {
            return Ok(snapshot);
        }

        let mut current = load_active(&tx, ledger)?;
        check_lease(&current, request.lease, now)?;
        if request.index == 0 || request.index >= current.next {
            return Err(StoreError::invalid(format!(
                "snapshot index must name a committed entry below {}",
                current.next
            )));
        }

        if snapshot(&tx, ledger)?.is_some_and(|old| request.index < old.index) {
            return Err(StoreError::conflict(
                "snapshot index is older than the current snapshot",
            ));
        }

        let position = sql_position(request.index)?;
        let released = released_bytes(&tx, RELEASED_THROUGH, ledger, position)?;
        tx.prepare_cached(DELETE_THROUGH)?
            .execute(params![ledger, position])?;
        let snapshot = Snapshot {
            index: request.index,
            writer,
            committed_ms: now.as_ms(),
            data: request.data.clone(),
        };
        tx.prepare_cached(PUT_SNAPSHOT)?
            .execute(params![ledger, records::encode(&snapshot)?])?;
        current.first = current.first.max(request.index + 1);
        current.bytes = current.bytes.saturating_sub(released);
        update_ledger(&tx, &current)?;
        receipts::insert(
            &tx,
            self.scope,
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
        now: UnixMillis,
    ) -> Result<Option<Lease>> {
        if !request.release && !(1..=MAX_LEASE_MS).contains(&request.ttl_ms) {
            return Err(StoreError::invalid(
                "lease lifetime must be between 1 ms and 10 minutes",
            ));
        }

        let tx = self.connection.write()?;
        let mut current = load_active(&tx, ledger)?;
        let held = match current.lease {
            Some(lease) if now < lease.expires_at && holds(&tx, lease.holder)? => Some(lease),
            _ => None,
        };
        let next = match (held, request.release) {
            (Some(lease), _) if lease.holder != holder => {
                return Err(StoreError::conflict(
                    "ledger lease is held by another writer",
                ));
            }
            (_, true) => None,
            (held, false) => Some(Lease {
                holder,
                token: held.map_or_else(LeaseToken::new, |lease| lease.token),
                expires_at: now.after(request.ttl_ms),
            }),
        };
        current.lease = next;
        update_ledger(&tx, &current)?;
        tx.commit()?;
        Ok(next)
    }

    pub fn read_ledger(&self, ledger: LedgerId, query: Query) -> Result<Page> {
        let current = load_active(&self.connection, ledger)?;
        let mut from = query.from.max(1);
        let mut covered = None;
        if from < current.first {
            covered = Some(snapshot(&self.connection, ledger)?.ok_or_else(|| {
                StoreError::conflict(format!(
                    "ledger entries before {} were truncated",
                    current.first
                ))
            })?);
            from = current.first;
        }

        let limit = query.limit.clamp(1, MAX_READ_ENTRIES);
        // No entry lies past the tail, so a later start reads nothing either way.
        let start = sql_position(from.min(current.next))?;
        let rows = self
            .connection
            .prepare_cached(READ_ENTRIES)?
            .query_map(
                params![ledger, start, records::signed(limit as u64)?],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let mut entries = Vec::new();
        let mut bytes = 0;
        for (size, record) in rows {
            let size = records::unsigned(size)?;
            if !entries.is_empty() && bytes + size > MAX_READ_BYTES as u64 {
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

fn snapshot(connection: &Connection, ledger: LedgerId) -> Result<Option<Snapshot>> {
    records::get(connection, SNAPSHOT, [ledger])
}

fn check_lease(ledger: &Ledger, token: Option<LeaseToken>, now: UnixMillis) -> Result<()> {
    let held = ledger.lease.filter(|lease| now < lease.expires_at);
    match (held, token) {
        (Some(lease), Some(token)) if lease.token == token => Ok(()),
        (Some(_), _) => Err(StoreError::conflict(
            "ledger lease is held by another writer",
        )),
        (None, Some(_)) => Err(StoreError::conflict("ledger lease expired")),
        (None, None) => Ok(()),
    }
}

fn holds(connection: &Connection, holder: Writer) -> Result<bool> {
    Ok(match holder {
        Writer::Operator | Writer::Controller => true,
        Writer::Attempt { instance, attempt } => {
            let instance = find_instance(connection, instance)?;
            instance.attempt == attempt && instance.desired == DesiredState::Running
        }
    })
}

pub(crate) fn pin(
    connection: &Connection,
    project: ProjectId,
    bindings: &mut [Binding],
) -> Result<()> {
    Binding::validate_all(bindings)?;
    for binding in bindings {
        let ledger: Ledger =
            named::find_named(connection, Scope::Project(project), binding.name.as_str())?;
        if binding.ledger.is_some_and(|pinned| pinned != ledger.id) {
            return Err(StoreError::conflict(format!(
                "ledger {} no longer names its pinned ledger",
                binding.name
            )));
        }

        binding.ledger = Some(ledger.id);
    }
    Ok(())
}

pub(crate) fn check(
    connection: &Connection,
    project: ProjectId,
    bindings: &[Binding],
) -> Result<()> {
    pin(connection, project, &mut bindings.to_vec())
}

fn bound(connection: &Connection, ledger: &Ledger) -> Result<bool> {
    Ok(records::count(
        connection,
        BINDINGS,
        params![ledger.id, ledger.name, ledger.project],
    )? != 0)
}

#[cfg(test)]
mod tests;
