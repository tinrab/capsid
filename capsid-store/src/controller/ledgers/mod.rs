mod reports;
mod routes;
mod segments;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    LedgerId, ProjectId, RequestId, Valid,
    ledger::{Binding, DEFAULT_MAX_MIB, Ledger, Spec, State},
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

pub(crate) use self::{routes::ledger_routes, segments::forget};
use crate::{
    controller::{ControllerStore, projects::quota},
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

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
                AND json_extract(json_each.value, '$.name') = ?2)";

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
    Create { spec: Spec, ledger: Ledger },

    Remove { target: String, ledger: Ledger },
}

fn insert(connection: &Connection, ledger: &Ledger) -> Result<()> {
    records::execute(
        connection,
        INSERT_LEDGER,
        params![ledger.id, ledger.name, records::encode(ledger)?],
    )?;
    Ok(())
}

pub(crate) fn load(connection: &Connection, id: LedgerId) -> Result<Ledger> {
    records::find(connection, LEDGER_BY_ID, [id], Resource::Ledger, id)
}

pub(crate) fn active(connection: &Connection) -> Result<Vec<Ledger>> {
    records::list(connection, ACTIVE_LEDGERS, [])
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
            max_mib: spec.max_mib.unwrap_or(DEFAULT_MAX_MIB),
            spread: spec.spread.clone(),
            state: State::Active,
            generation: 0,
            sequencer: None,
            replicas: Vec::new(),
            previous: Vec::new(),
            segments: Vec::new(),
            snapshot: None,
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

    pub fn list_ledgers(&self) -> Result<Vec<Ledger>> {
        records::list(&self.connection, LIST_LEDGERS, [self.scope.glob()])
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
    // once their routes name it as removed.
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
