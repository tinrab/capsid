mod assignment;
mod forks;
pub(crate) mod keys;
mod lineage;
mod objects;
mod readers;
mod reports;
mod restoring;
mod routes;
mod segments;
mod shards;

use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    LedgerId, Name, ProjectId, RequestId, Valid,
    event::{Detail, Kind as EventKind},
    ledger::{
        Binding, DEFAULT_KEEP_SNAPSHOTS, DEFAULT_MAX_MIB, Ledger, LedgerStatus, SetRequest, Shard,
        Spec, State, Writer,
    },
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

pub(crate) use self::{
    assignment::{check_alone, has_shards, held as held_shards},
    objects::{check_bucket_unkept, check_unkept, sweep_overdue},
    reports::owner,
    routes::ledger_routes,
    segments::{confirm, forget, recovering, settled},
    shards::{active_shards, find_numbered, get_shard, update_shard},
};
use crate::{
    controller::{
        ControllerStore,
        bindings::{self, Bound},
        events,
        ledgers::keys::LEDGER_KEYS,
        measures,
        projects::{self, quota},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const INSERT_LEDGER: &str =
    "INSERT INTO ledgers (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const LEDGER_BY_ID: &str = "SELECT record FROM ledgers WHERE id = ?1";

const LIST_LEDGERS: &str = concat!(
    "
    SELECT record FROM ledgers
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY name"
);

const LEDGER_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM ledgers)";

// What the shards of the projects in `?1` store, as their sequencers last
// reported.
const STORED_BYTES: &str = concat!(
    "
    SELECT COALESCE(SUM(json_extract(p.record, '$.stored_bytes')), 0)
    FROM ledger_positions p
    JOIN ledger_shards s ON s.id = p.shard
    WHERE ",
    in_scope!("?1"),
);

// How many shards a ledger has, how many of them take no calls, and what they
// store.
const LEDGER_SUMS: &str = "
    SELECT
        COUNT(*),
        COALESCE(SUM(s.state = 'lost' OR json_extract(s.record, '$.waiting') IS NOT NULL
            OR json_extract(s.record, '$.stopped') IS NOT NULL), 0),
        COALESCE(SUM(json_extract(p.record, '$.stored_bytes')), 0)
    FROM ledger_shards s
    LEFT JOIN ledger_positions p ON p.shard = s.id
    WHERE s.ledger = ?1 AND s.state <> 'removed'";

// The writer holding the first shard's claim of each ledger.
const LIST_HOLDERS: &str = "
    SELECT ledger, json_extract(record, '$.holder.writer') FROM ledger_shards
    WHERE number = 0 AND state = 'active' AND json_extract(record, '$.holder') IS NOT NULL";

const UPDATE_LEDGER: &str = "UPDATE ledgers SET name = ?2, record = ?3 WHERE id = ?1";

named::named!(Ledger {
    id: LedgerId,
    resource: Ledger,
    table: "ledgers",
    held
});

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        spec: Spec,

        ledger: LedgerId,
    },

    Fork {
        source: LedgerId,

        name: Name,

        // As the request had it, since the source's tail moves on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at: Option<u64>,

        ledger: LedgerId,
    },

    Remove {
        target: String,

        ledger: LedgerId,
    },
}

impl events::Evented for Ledger {
    const KIND: EventKind = EventKind::Ledger;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.to_string())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(_: Option<&Self>, _: &Self) -> Vec<Detail> {
        Vec::new()
    }
}

// The named ledgers of the projects in `scope`.
pub(crate) fn in_scope(connection: &Connection, scope: Scope) -> Result<Vec<Ledger>> {
    records::list(connection, LIST_LEDGERS, [scope.glob()])
}

// What the ledgers of the projects in `scope` store. Sizes come from the
// sequencers' reports, so a project can go over its quota by what it appends
// between two of them.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    quota::stored_mib(connection, STORED_BYTES, scope)
}

// A removed ledger too, unlike a lookup through `Named`.
pub(crate) fn get(connection: &Connection, id: LedgerId) -> Result<Option<Ledger>> {
    records::get(connection, LEDGER_BY_ID, [id])
}

fn insert(connection: &Connection, ledger: &Ledger, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_LEDGER,
        params![
            ledger.id,
            ledger.project,
            ledger.name,
            records::encode(ledger)?
        ],
    )?;
    events::record(connection, None, ledger, now)
}

pub(crate) fn update(connection: &Connection, ledger: &Ledger, now: UnixMillis) -> Result<()> {
    let before = get(connection, ledger.id)?;
    if before.as_ref() == Some(ledger) {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_LEDGER,
        params![
            ledger.id,
            (ledger.state != State::Removed).then_some(&ledger.name),
            records::encode(ledger)?
        ],
        Resource::Ledger,
        ledger.id,
    )?;
    events::record(connection, before.as_ref(), ledger, now)
}

// Takes everything of a ledger but its record.
fn remove(connection: &Connection, ledger: &mut Ledger, now: UnixMillis) -> Result<()> {
    objects::forget_ledger(connection, ledger.id)?;
    shards::delete_shards(connection, ledger.id)?;
    LEDGER_KEYS.delete(connection, ledger.id)?;
    measures::forget(connection, &ledger.id.to_string())?;
    ledger.state = State::Removed;
    ledger.source = None;
    update(connection, ledger, now)
}

// A ledger with what its shards add up to, and its readers.
pub(crate) fn status(connection: &Connection, ledger: Ledger) -> Result<LedgerStatus> {
    let readers = readers::status(connection, &ledger)?;
    records::one_row(connection, LEDGER_SUMS, [ledger.id], |row| {
        Ok(LedgerStatus {
            shards: row.get(0)?,
            waiting: row.get(1)?,
            stored_bytes: row.get(2)?,
            readers,
            ledger,
        })
    })
}

// The ledger that an earlier attempt of the request made or removed.
fn replayed(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    select: impl FnOnce(Receipt) -> Option<LedgerId>,
) -> Result<Option<Ledger>> {
    receipts::replay(connection, scope, RequestKind::Ledger, request, select)?
        .map(|id| records::find(connection, LEDGER_BY_ID, [id], Resource::Ledger, id))
        .transpose()
}

impl ControllerStore {
    pub fn create_ledger(
        &mut self,
        request: RequestId,
        spec: Valid<Spec>,
        now: UnixMillis,
    ) -> Result<Ledger> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        let replayed = replayed(&tx, self.scope, request, |receipt| match receipt {
            Receipt::Create { spec: old, ledger } if old == spec => Some(ledger),
            _ => None,
        })?;
        if let Some(ledger) = replayed {
            return Ok(ledger);
        }

        let mut admitted = spec.clone();
        projects::terms_for(&tx, project, self.home)?.admit_ledger(&mut admitted)?;
        named::ensure_free::<Ledger>(&tx, project, spec.name.as_str())?;
        quota::admit_record(&tx, self.home, project, Limit::Ledgers)?;
        let count = spec.shards();
        quota::admit_records(
            &tx,
            self.home,
            project,
            Limit::LedgerShards,
            u64::from(count),
        )?;
        let ledger = Ledger {
            id: LedgerId::new(),
            project,
            name: spec.name.clone(),
            max_shards: spec.max_shards(),
            max_mib: admitted.max_mib.unwrap_or(DEFAULT_MAX_MIB),
            hold_mib: spec.hold_mib,
            spread: spec.spread.clone(),
            keep_snapshots: spec.keep_snapshots.unwrap_or(DEFAULT_KEEP_SNAPSHOTS),
            state: State::Active,
            next_shard: count,
            forgotten: 0,
            source: None,
        };
        ledger.check_hold()?;
        insert(&tx, &ledger, now)?;
        for number in 0..count {
            shards::insert_shard(&tx, &mut shards::new_shard(&ledger, number))?;
        }

        let receipt = Receipt::Create {
            spec,
            ledger: ledger.id,
        };
        receipts::insert(&tx, self.scope, RequestKind::Ledger, request, &receipt, now)?;
        tx.commit()?;
        Ok(ledger)
    }

    // Changes the limits of a ledger, as far as the project's profile allows.
    pub fn set_ledger(
        &mut self,
        target: impl Into<Target<LedgerId>>,
        change: &Valid<SetRequest>,
        now: UnixMillis,
    ) -> Result<Ledger> {
        let tx = self.connection.write()?;
        let mut ledger: Ledger = named::find_named(&tx, self.scope, target)?;
        if let Some(mib) = change.max_mib {
            let mut spec = Spec {
                max_mib: Some(mib),
                ..Spec::new(ledger.name.clone())
            };
            projects::terms_for(&tx, ledger.project, self.home)?.admit_ledger(&mut spec)?;
            ledger.max_mib = mib;
        }

        if let Some(shards) = change.max_shards {
            ledger.max_shards = shards;
        }

        if change.hold_mib.is_some() {
            ledger.hold_mib = change.hold_mib;
        }

        if let Some(keep) = change.keep_snapshots {
            ledger.keep_snapshots = keep;
        }

        ledger.check_hold()?;
        update(&tx, &ledger, now)?;
        tx.commit()?;
        Ok(ledger)
    }

    // Has a shard that is stopped, or that waits for its workers after a restore,
    // go on from the best copy that is left, without the acknowledged entries
    // that are missing from it.
    pub fn reopen_shard(
        &mut self,
        target: impl Into<Target<LedgerId>>,
        number: u32,
        now: UnixMillis,
    ) -> Result<Shard> {
        let tx = self.connection.write()?;
        let ledger: Ledger = named::find_named(&tx, self.scope, target)?;
        let mut shard = find_numbered(&tx, &ledger, number)?;
        if shard.stopped.take().is_none() && shard.recovering.take().is_none() {
            if shard.reopening {
                return Ok(shard);
            }
            return Err(StoreError::conflict(format!(
                "shard {} is not stopped",
                shard.label()
            )));
        }

        shard.reopening = true;
        shard.generation += 1;
        shard.waiting = Some("its sequencer starts with what is left of its entries".to_owned());
        update_shard(&tx, &mut shard, now)?;
        tx.commit()?;
        Ok(shard)
    }

    pub fn list_ledgers(&self) -> Result<Vec<LedgerStatus>> {
        in_scope(&self.connection, self.scope)?
            .into_iter()
            .map(|ledger| status(&self.connection, ledger))
            .collect()
    }

    pub fn ledger_status(&self, target: impl Into<Target<LedgerId>>) -> Result<LedgerStatus> {
        status(&self.connection, self.find_ledger(target)?)
    }

    pub fn find_ledger(&self, target: impl Into<Target<LedgerId>>) -> Result<Ledger> {
        named::find_named(&self.connection, self.scope, target)
    }

    // Whether a worker's routes may come to name a ledger, so that a change
    // to them answers its poll.
    pub fn has_ledger_routes(&self) -> Result<bool> {
        records::exists(&self.connection, LEDGER_EXISTS, [])
    }

    // Removes a ledger that nothing binds.
    pub fn remove_ledger(
        &mut self,
        target: impl Into<Target<LedgerId>>,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Ledger> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = replayed(&tx, self.scope, request, |receipt| match receipt {
            Receipt::Remove {
                target: old,
                ledger,
            } if target.matches(&ledger, &old) => Some(ledger),
            _ => None,
        })?;
        if let Some(ledger) = replayed {
            return Ok(ledger);
        }

        let mut ledger: Ledger = named::find_named(&tx, self.scope, &target)?;
        bindings::ensure_unused(&tx, ledger.project, Bound::Ledger(ledger.id))?;
        remove(&tx, &mut ledger, now)?;
        let receipt = Receipt::Remove {
            target: target.to_string(),
            ledger: ledger.id,
        };
        receipts::insert(&tx, self.scope, RequestKind::Ledger, request, &receipt, now)?;
        tx.commit()?;
        Ok(ledger)
    }
}

pub(crate) fn pin(
    connection: &Connection,
    project: ProjectId,
    bindings: &mut [Binding],
) -> Result<()> {
    Binding::validate_all(&*bindings)?;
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

// The writer holding the claim of each ledger's shard 0, as its sequencer last
// reported.
pub(crate) fn holders(connection: &Connection) -> Result<BTreeMap<LedgerId, Writer>> {
    records::rows(connection, LIST_HOLDERS, [], |row| {
        Ok((row.get(0)?, row.get::<_, String>(1)?))
    })?
    .into_iter()
    .map(|(ledger, writer)| Ok((ledger, records::decode(&writer)?)))
    .collect()
}

pub(crate) fn check(
    connection: &Connection,
    project: ProjectId,
    bindings: &[Binding],
) -> Result<()> {
    pin(connection, project, &mut bindings.to_vec())
}

#[cfg(test)]
mod tests;
