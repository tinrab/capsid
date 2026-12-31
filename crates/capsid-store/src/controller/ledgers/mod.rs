pub(crate) mod keys;
mod objects;
mod reports;
mod restoring;
mod routes;
mod segments;

use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    LedgerId, Name, ProjectId, RequestId, Valid,
    event::{Detail, Kind as EventKind},
    ledger::{
        Binding, DEFAULT_KEEP_SNAPSHOTS, DEFAULT_MAX_MIB, Fork, Ledger, SetRequest, Spec, State,
        Writer,
    },
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

pub(crate) use self::{
    objects::{check_bucket_unkept, check_unkept},
    reports::owner,
    routes::ledger_routes,
    segments::{confirm, forget, recovering, settled},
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

const LIST_ACTIVE_LEDGERS: &str = "
    SELECT record FROM ledgers
    WHERE json_extract(record, '$.state') = 'active'
    ORDER BY rowid";

const LEDGER_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM ledgers)";

// What the active ledgers of the projects in `?1` store, as their sequencers
// last reported.
const STORED_BYTES: &str = concat!(
    "
    SELECT COALESCE(SUM(json_extract(record, '$.reported.stored_bytes')), 0) FROM ledgers
    WHERE json_extract(record, '$.state') = 'active'
        AND (",
    in_scope!("?1"),
    ")"
);

// What events say of a ledger that comes back from a backup, and of one whose
// sequencer doesn't start.
const RESTORING: &str = "restoring";

const STOPPED: &str = "stopped";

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
        if self.restoring {
            RESTORING.to_owned()
        } else if self.stopped.is_some() {
            STOPPED.to_owned()
        } else {
            self.state.to_string()
        }
    }

    // A move is noted where its reason is known.
    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let known = before.and_then(|before| before.stopped.as_ref());
        after
            .stopped
            .iter()
            .filter(|reason| known != Some(reason))
            .map(|reason| Detail::Reason {
                reason: reason.clone(),
            })
            .collect()
    }
}

// A ledger with the default limits, which waits for its workers.
fn new_ledger(project: ProjectId, name: Name) -> Ledger {
    Ledger {
        id: LedgerId::new(),
        project,
        name,
        max_mib: DEFAULT_MAX_MIB,
        spread: None,
        keep_snapshots: DEFAULT_KEEP_SNAPSHOTS,
        state: State::Active,
        generation: 0,
        sequencer: None,
        replicas: Vec::new(),
        previous: Vec::new(),
        segments: Vec::new(),
        snapshots: Vec::new(),
        fork: None,
        restoring: false,
        stopped: None,
        reopening: false,
        recovering: None,
        reported: None,
        waiting: Some("the leader has not yet chosen its workers".to_owned()),
        moved_at: UnixMillis::from_ms(0),
    }
}

// The named ledgers of the projects in `scope`.
pub(crate) fn in_scope(connection: &Connection, scope: Scope) -> Result<Vec<Ledger>> {
    records::list(connection, LIST_LEDGERS, [scope.glob()])
}

pub(crate) fn active(connection: &Connection) -> Result<Vec<Ledger>> {
    records::list(connection, LIST_ACTIVE_LEDGERS, [])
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

// Takes everything of a ledger but its record, whose workers delete its entries
// once their routes no longer name it.
fn remove(connection: &Connection, ledger: &mut Ledger, now: UnixMillis) -> Result<()> {
    objects::forget(connection, ledger.id)?;
    LEDGER_KEYS.delete(connection, ledger.id)?;
    measures::forget(connection, &ledger.id.to_string())?;
    ledger.state = State::Removed;
    ledger.sequencer = None;
    ledger.replicas.clear();
    ledger.previous.clear();
    ledger.stopped = None;
    ledger.recovering = None;
    ledger.waiting = None;
    update(connection, ledger, now)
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
        let ledger = Ledger {
            max_mib: admitted.max_mib.unwrap_or(DEFAULT_MAX_MIB),
            spread: spec.spread.clone(),
            keep_snapshots: spec.keep_snapshots.unwrap_or(DEFAULT_KEEP_SNAPSHOTS),
            ..new_ledger(project, spec.name.clone())
        };
        insert(&tx, &ledger, now)?;
        let receipt = Receipt::Create {
            spec,
            ledger: ledger.id,
        };
        receipts::insert(&tx, self.scope, RequestKind::Ledger, request, &receipt, now)?;
        tx.commit()?;
        Ok(ledger)
    }

    // The ledger that an earlier attempt of the fork made: the same request's,
    // or an unfinished copy of the same source, which then goes on.
    pub fn find_ledger_fork(
        &self,
        request: RequestId,
        source: LedgerId,
        name: &Name,
        at: Option<u64>,
    ) -> Result<Option<Ledger>> {
        let replayed = replayed(
            &self.connection,
            self.scope,
            request,
            |receipt| match receipt {
                Receipt::Fork {
                    source: old_source,
                    name: old_name,
                    at: old_at,
                    ledger,
                } if (old_source, &old_name, old_at) == (source, name, at) => Some(ledger),
                _ => None,
            },
        )?;
        if let Some(ledger) = replayed {
            if ledger.state == State::Removed {
                return Err(StoreError::conflict(format!(
                    "the copy to ledger {name} failed, or the ledger was removed since"
                )));
            }
            return Ok(Some(ledger));
        }

        let source: Ledger = named::find_named(&self.connection, self.scope, source)?;
        let named: Option<Ledger> = named::get_in(&self.connection, source.project, name)?;
        Ok(named.filter(|ledger| {
            ledger.fork.is_some_and(|fork| {
                fork.source == source.id && at.is_none_or(|index| index == fork.at)
            })
        }))
    }

    // A new ledger named `name` that the API fills with what `source` held
    // through `through`, which is `at` if the request had it; it has the
    // source's limits, and refuses every call but the copy's until
    // `finish_fork`.
    pub fn fork_ledger(
        &mut self,
        request: RequestId,
        source: LedgerId,
        name: &Name,
        at: Option<u64>,
        through: u64,
        now: UnixMillis,
    ) -> Result<Ledger> {
        if let Some(ledger) = self.find_ledger_fork(request, source, name, at)? {
            return Ok(ledger);
        }

        let tx = self.connection.write()?;
        let source: Ledger = named::find_named(&tx, self.scope, source)?;
        named::ensure_free::<Ledger>(&tx, source.project, name.as_str())?;
        quota::admit_record(&tx, self.home, source.project, Limit::Ledgers)?;
        let ledger = Ledger {
            max_mib: source.max_mib,
            spread: source.spread.clone(),
            keep_snapshots: source.keep_snapshots,
            fork: Some(Fork {
                source: source.id,
                at: through,
            }),
            ..new_ledger(source.project, name.clone())
        };
        insert(&tx, &ledger, now)?;
        let receipt = Receipt::Fork {
            source: source.id,
            name: name.clone(),
            at,
            ledger: ledger.id,
        };
        receipts::insert(&tx, self.scope, RequestKind::Ledger, request, &receipt, now)?;
        tx.commit()?;
        Ok(ledger)
    }

    // Ends a fork's copy, so the ledger takes every call.
    pub fn finish_fork(&mut self, ledger: LedgerId, now: UnixMillis) -> Result<Ledger> {
        let tx = self.connection.write()?;
        let mut ledger: Ledger = named::find_named(&tx, self.scope, ledger)?;
        if ledger.fork.take().is_some() {
            update(&tx, &ledger, now)?;
            tx.commit()?;
        }
        Ok(ledger)
    }

    // Removes a fork whose copy can't be finished.
    pub fn cancel_fork(&mut self, ledger: LedgerId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        if let Some(mut ledger) = get(&tx, ledger)?.filter(|ledger| ledger.fork.is_some()) {
            remove(&tx, &mut ledger, now)?;
        }
        tx.commit()
    }

    // Changes what a ledger may store and how many snapshots it keeps, as far
    // as the project's profile allows.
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
                name: ledger.name.clone(),
                max_mib: Some(mib),
                spread: None,
                keep_snapshots: None,
            };
            projects::terms_for(&tx, ledger.project, self.home)?.admit_ledger(&mut spec)?;
            ledger.max_mib = mib;
        }

        if let Some(keep) = change.keep_snapshots {
            ledger.keep_snapshots = keep;
        }

        update(&tx, &ledger, now)?;
        tx.commit()?;
        Ok(ledger)
    }

    // Has a ledger that is stopped, or that waits for its workers after a
    // restore, go on from the best copy that is left, without the acknowledged
    // entries that are missing from it.
    pub fn reopen_ledger(
        &mut self,
        target: impl Into<Target<LedgerId>>,
        now: UnixMillis,
    ) -> Result<Ledger> {
        let tx = self.connection.write()?;
        let mut ledger: Ledger = named::find_named(&tx, self.scope, target)?;
        if ledger.stopped.take().is_none() && ledger.recovering.take().is_none() {
            if ledger.reopening {
                return Ok(ledger);
            }
            return Err(StoreError::conflict(format!(
                "ledger {} is not stopped",
                ledger.name
            )));
        }

        ledger.reopening = true;
        ledger.generation += 1;
        ledger.waiting = Some("its sequencer starts with what is left of its entries".to_owned());
        update(&tx, &ledger, now)?;
        tx.commit()?;
        Ok(ledger)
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

#[cfg(test)]
mod tests;
