pub(crate) mod keys;
mod objects;
mod reports;
mod routes;
mod segments;

use std::collections::BTreeMap;

use capsid_core::units::MIB;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    LedgerId, Name, ProjectId, RequestId, Valid,
    ledger::{Binding, DEFAULT_KEEP_SNAPSHOTS, DEFAULT_MAX_MIB, Fork, Ledger, Spec, State, Writer},
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

pub(crate) use self::{
    objects::{check_bucket_unkept, check_unkept},
    reports::owner,
    routes::ledger_routes,
    segments::{forget, settled},
};
use crate::{
    controller::{
        ControllerStore, measures,
        projects::{self, quota},
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const FORGET_KEY: &str = "DELETE FROM ledger_keys WHERE ledger = ?1";

const NAME_TAKEN: &str = "SELECT EXISTS(SELECT 1 FROM ledgers WHERE name = ?1 AND project = ?2)";

const INSERT_LEDGER: &str = "
    INSERT INTO ledgers (id, name, record, project)
    VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))";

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

const ACTIVE_LEDGERS: &str = "
    SELECT record FROM ledgers
    WHERE json_extract(record, '$.state') = 'active'
    ORDER BY rowid";

const ANY_LEDGER: &str = "SELECT EXISTS(SELECT 1 FROM ledgers)";

// What the active ledgers of the projects in `?1` store, as their sequencers
// last reported.
const STORED: &str = concat!(
    "
    SELECT COALESCE(SUM(json_extract(record, '$.reported.stored_bytes')), 0) FROM ledgers
    WHERE json_extract(record, '$.state') = 'active'
        AND (",
    in_scope!("?1"),
    ")"
);

const UPDATE_LEDGER: &str = "UPDATE ledgers SET record = ?2 WHERE id = ?1";

const RELEASE_NAME: &str = "UPDATE ledgers SET name = NULL, record = ?2 WHERE id = ?1";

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
                AND json_extract(json_each.value, '$.name') = ?2)
        + (SELECT COUNT(*) FROM script_versions v
            JOIN scripts s ON s.id = v.script,
            json_each(v.record, '$.spec.ledgers')
            WHERE s.removed_at IS NULL
                AND json_extract(json_each.value, '$.ledger') = ?1)";

impl Named for Ledger {
    type Id = LedgerId;

    const RESOURCE: Resource = Resource::Ledger;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM ledgers
        WHERE name IS NOT NULL AND id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM ledgers
        WHERE name IS NOT NULL AND name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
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

    Fork {
        source: LedgerId,
        name: String,
        at: u64,
        ledger: Ledger,
    },
}

fn insert(connection: &Connection, ledger: &Ledger) -> Result<()> {
    records::execute(
        connection,
        INSERT_LEDGER,
        params![ledger.id, ledger.name, records::encode(ledger)?],
    )?;
    Ok(())
}

fn load(connection: &Connection, id: LedgerId) -> Result<Ledger> {
    records::find(connection, LEDGER_BY_ID, [id], Resource::Ledger, id)
}

// The named ledgers of the projects in `scope`.
pub(crate) fn in_scope(connection: &Connection, scope: Scope) -> Result<Vec<Ledger>> {
    records::list(connection, LIST_LEDGERS, [scope.glob()])
}

pub(crate) fn active(connection: &Connection) -> Result<Vec<Ledger>> {
    records::list(connection, ACTIVE_LEDGERS, [])
}

// What the ledgers of the projects in `scope` store.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    let bytes: Option<u64> = records::value(connection, STORED, [scope.glob()])?;
    Ok(bytes.unwrap_or_default().div_ceil(MIB))
}

// Whether the ledgers of the project, or of the subtree of a level above it,
// hold as much as that level's `ledger_mib` quota, so appends and claims are
// refused. Sizes come from the sequencers' reports, so a project can go over
// by what it appends between two of them.
fn storage_full(connection: &Connection, project: ProjectId) -> Result<bool> {
    let terms = projects::terms(connection, project)?;
    for (level, at) in terms.levels.iter().enumerate() {
        if let Some(bound) = terms.level_limit(level, Limit::LedgerMib)
            && stored_mib(connection, Scope::Subtree(at.project))? >= bound.value
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn get(connection: &Connection, id: LedgerId) -> Result<Option<Ledger>> {
    records::get(connection, LEDGER_BY_ID, [id])
}

pub(crate) fn save(connection: &Connection, ledger: &Ledger) -> Result<()> {
    records::update(
        connection,
        UPDATE_LEDGER,
        params![ledger.id, records::encode(ledger)?],
        Resource::Ledger,
        ledger.id,
    )
}

impl ControllerStore {
    pub fn create_ledger(&mut self, request: RequestId, spec: Valid<Spec>) -> Result<Ledger> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        let mut admitted = spec.clone();
        projects::terms_for(&tx, project, self.home)?.admit_ledger(&mut admitted)?;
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
            max_mib: admitted.max_mib.unwrap_or(DEFAULT_MAX_MIB),
            spread: spec.spread.clone(),
            keep_snapshots: spec.keep_snapshots.unwrap_or(DEFAULT_KEEP_SNAPSHOTS),
            state: State::Active,
            generation: 0,
            sequencer: None,
            replicas: Vec::new(),
            previous: Vec::new(),
            segments: Vec::new(),
            snapshots: Vec::new(),
            fork: None,
            reported: None,
            waiting: Some("the leader has not yet chosen its workers".to_owned()),
            moved_at: UnixMillis::from_ms(0),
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

    // A new ledger named `name` that the API fills with what `source` held
    // through `at`; it has the source's limits, and refuses every call but
    // the copy's until `finish_fork`. The same fork again, before it is
    // finished, answers the ledger so its copy goes on.
    pub fn fork_ledger(
        &mut self,
        request: RequestId,
        source: impl Into<Target<LedgerId>>,
        name: &Name,
        at: u64,
    ) -> Result<Ledger> {
        let tx = self.connection.write()?;
        let source: Ledger = named::find_named(&tx, self.scope, source)?;
        let fork = Fork {
            source: source.id,
            at,
        };
        if let Some(ledger) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request,
            |old: Receipt| match old {
                Receipt::Fork {
                    source: old,
                    name: named,
                    at: old_at,
                    ledger,
                } if old == source.id && named == name.as_str() && old_at == at => Some(ledger),
                _ => None,
            },
        )? {
            return Ok(ledger);
        }

        let existing: Option<Ledger> = named::get_named(
            &tx,
            Scope::Project(source.project),
            &Target::Name(name.to_string()),
        )?;
        if let Some(existing) = existing {
            if existing.fork == Some(fork) {
                return Ok(existing);
            }
            return Err(StoreError::conflict("ledger name is already in use"));
        }

        quota::admit_record(&tx, self.home, source.project, Limit::Ledgers)?;
        let ledger = Ledger {
            id: LedgerId::new(),
            project: source.project,
            name: name.clone(),
            max_mib: source.max_mib,
            spread: source.spread.clone(),
            keep_snapshots: source.keep_snapshots,
            state: State::Active,
            generation: 0,
            sequencer: None,
            replicas: Vec::new(),
            previous: Vec::new(),
            segments: Vec::new(),
            snapshots: Vec::new(),
            fork: Some(fork),
            reported: None,
            waiting: Some("the leader has not yet chosen its workers".to_owned()),
            moved_at: UnixMillis::from_ms(0),
        };
        insert(&tx, &ledger)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Ledger,
            request,
            &Receipt::Fork {
                source: source.id,
                name: name.to_string(),
                at,
                ledger: ledger.clone(),
            },
        )?;
        tx.commit()?;
        Ok(ledger)
    }

    // Ends a fork's copy, so the ledger takes every call.
    pub fn finish_fork(&mut self, ledger: LedgerId) -> Result<Ledger> {
        let tx = self.connection.write()?;
        let mut found: Ledger = named::find_named(&tx, self.scope, ledger)?;
        if found.fork.take().is_some() {
            save(&tx, &found)?;
            tx.commit()?;
        }
        Ok(found)
    }

    pub fn list_ledgers(&self) -> Result<Vec<Ledger>> {
        in_scope(&self.connection, self.scope)
    }

    pub fn find_ledger(&self, target: impl Into<Target<LedgerId>>) -> Result<Ledger> {
        named::find_named(&self.connection, self.scope, target)
    }

    // Whether a worker's routes may come to name a ledger, so that a change
    // to them answers its poll.
    pub fn has_ledger_routes(&self) -> Result<bool> {
        records::exists(&self.connection, ANY_LEDGER, [])
    }

    // Removes a ledger that nothing binds; its workers delete its entries
    // once their routes no longer name it.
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

        objects::forget(&tx, ledger.id)?;
        records::execute(&tx, FORGET_KEY, [ledger.id])?;
        ledger.state = State::Removed;
        ledger.sequencer = None;
        ledger.replicas.clear();
        ledger.previous.clear();
        ledger.waiting = None;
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
        measures::forget(&tx, &ledger.id.to_string())?;
        tx.commit()?;
        Ok(ledger)
    }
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

// The writer holding each active ledger's claim, as its sequencer last
// reported.
pub(crate) fn holders(connection: &Connection) -> Result<BTreeMap<LedgerId, Writer>> {
    Ok(active(connection)?
        .into_iter()
        .filter_map(|ledger| Some((ledger.id, ledger.reported?.holder?)))
        .collect())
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
