use capsid_authority::Changed;
use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    CallId, FunctionId, InstanceSpec, Validate,
    function::{
        Content, Counts, DeployRequest, Function, Inspection, Lease, NewCall, Revision,
        RunnerInspection, RunnerState, Spec, State, Stored, Summary,
    },
    job::schedule::{self, Concurrency},
    project::Limit,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, bundles, datasets, egress,
        functions::{
            calls::{self, Sender},
            find, find_callable, retire, revision, runners, update,
        },
        projects::{policy, quota, terms_for},
    },
    named,
    scope::in_scope,
};

const LIST: &str = concat!(
    "
    SELECT record FROM functions
    WHERE json_extract(record, '$.state') <> 'removed' AND (",
    in_scope!("?1"),
    ")
    ORDER BY rowid"
);

const NAMED: &str = "SELECT record FROM functions WHERE name = ?1 AND project = ?2";

const INSERT: &str = "
    INSERT INTO functions (id, name, record, project)
    VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))";

const PUT_REVISION: &str = "
    INSERT INTO function_revisions (function, number, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(function, number) DO UPDATE SET record = excluded.record";

// Revisions that no call waits for and no sandbox runs.
const DROP_REVISIONS: &str = "
    DELETE FROM function_revisions
    WHERE function = ?1 AND number <> ?2
        AND NOT EXISTS (
            SELECT 1 FROM function_calls c
            WHERE c.function = ?1 AND c.revision = function_revisions.number
                AND c.state IN ('queued', 'running'))
        AND NOT EXISTS (
            SELECT 1 FROM function_runners r
            WHERE r.function = ?1 AND r.revision = function_revisions.number)";

const OLD_REVISIONS: &str = "
    SELECT EXISTS(SELECT 1 FROM function_revisions WHERE function = ?1 AND number <> ?2)";

const ALL_REVISIONS: &str = "SELECT record FROM function_revisions";

// What an idle or busy sandbox goes by stays the same, so it may stay too.
fn same_sandbox(
    old: &Revision,
    spec: &Spec,
    manifest: &ContentDigest,
    sandbox: &InstanceSpec,
) -> bool {
    old.manifest == *manifest
        && old.sandbox == *sandbox
        && old.spec.reuse == spec.reuse
        && old.spec.calls_per_sandbox == spec.calls_per_sandbox
}

// A changed schedule starts from now; the others go on.
fn scheduled(
    spec: &Spec,
    old: Option<(&Spec, &Function)>,
    now: UnixMillis,
) -> Result<Option<schedule::State>> {
    let Some(schedule) = &spec.schedule else {
        return Ok(None);
    };
    if let Some((before, function)) = old
        && before.schedule.as_ref() == Some(schedule)
        && let Some(state) = &function.schedule
    {
        return Ok(Some(state.clone()));
    }
    Ok(Some(schedule::State {
        last_slot: now,
        next_slot: schedule.slots()?.next_after(now),
        ..Default::default()
    }))
}

pub(crate) fn counts(connection: &Connection, function: FunctionId) -> Result<Counts> {
    let mut counts = calls::counts(connection, function)?;
    for runner in runners::list(connection, function)? {
        match runner.state {
            RunnerState::Starting => counts.starting += 1,
            RunnerState::Idle => counts.idle += 1,
            RunnerState::Busy => counts.busy += 1,
            RunnerState::Retiring | RunnerState::Removed => {}
        }
    }
    Ok(counts)
}

impl ControllerStore {
    pub fn list_functions(&self) -> Result<Vec<Function>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn summarize_functions(&self) -> Result<Vec<Summary>> {
        let tx = self.connection.snapshot()?;
        records::list::<Function>(&tx, LIST, [self.scope.glob()])?
            .into_iter()
            .map(|function| {
                Ok(Summary {
                    counts: counts(&tx, function.id)?,
                    function,
                })
            })
            .collect()
    }

    // The functions that a controller pass looks at.
    pub fn functions_due(&self, due: &Changed<FunctionId>) -> Result<Vec<Function>> {
        match due {
            Changed::All => self.list_functions(),
            Changed::Only(ids) => ids
                .iter()
                .filter_map(|id| named::get_id::<Function>(&self.connection, id).transpose())
                .filter(|found| !matches!(found, Ok(function) if function.state == State::Removed))
                .collect(),
        }
    }

    pub fn find_function(&self, target: impl Into<Target<FunctionId>>) -> Result<Function> {
        named::find_named(&self.connection, self.scope, target)
    }

    // The same, or else the nearest one that a project above shares.
    pub fn find_callable_function(
        &self,
        target: impl Into<Target<FunctionId>>,
    ) -> Result<Function> {
        find_callable(&self.connection, self.scope, target)
    }

    pub fn function_revision(&self, function: &Function) -> Result<Revision> {
        revision(&self.connection, function.id, function.revision)
    }

    pub fn find_function_revision(&self, function: FunctionId, number: u32) -> Result<Revision> {
        revision(&self.connection, function, number)
    }

    pub fn function_revisions(&self) -> Result<Vec<Revision>> {
        records::list(&self.connection, ALL_REVISIONS, [])
    }

    // Creates the function, or gives the one with its name a new revision. Calls
    // that were sent before still run the old one.
    pub fn deploy_function(
        &mut self,
        request: &DeployRequest,
        manifest: ContentDigest,
        mut sandbox: InstanceSpec,
        now: UnixMillis,
    ) -> Result<Function> {
        request.validate()?;
        let project = self.project();
        let spec = &request.spec;
        let tx = self.connection.write()?;
        policy::check(&tx, self.home, project, &sandbox)?;
        terms_for(&tx, project, self.home)?.check_function(spec)?;
        bundles::check(&tx, project, &spec.launch.bundles)?;
        datasets::pin(&tx, project, &mut sandbox.datasets)?;
        egress::validate_selection(&tx, project, spec.launch.egress)?;
        let lease = request.lease_ms.map(|length_ms| Lease {
            length_ms,
            expires_at: now.after(length_ms),
        });
        let existing: Option<Function> = records::get(&tx, NAMED, params![&spec.name, project])?;
        let function = if let Some(mut function) = existing {
            let old = revision(&tx, function.id, function.revision)?;
            function.schedule = scheduled(spec, Some((&old.spec, &function)), now)?;
            if !same_sandbox(&old, spec, &manifest, &sandbox) {
                function.revision = function
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| StoreError::conflict("the function was deployed too often"))?;
            }

            function.shared = spec.shared;
            function.lease = lease;
            function.failures = 0;
            function.retry_at = None;
            function.blocked = None;
            update(&tx, &function)?;
            function
        } else {
            quota::admit_record(&tx, self.home, project, Limit::Functions)?;
            let function = Function {
                created_by: self.actor.clone(),
                id: FunctionId::new(),
                project,
                name: spec.name.clone(),
                state: State::Active,
                revision: 1,
                shared: spec.shared,
                lease,
                schedule: scheduled(spec, None, now)?,
                failures: 0,
                retry_at: None,
                blocked: None,
            };
            records::execute(
                &tx,
                INSERT,
                params![function.id, function.name, records::encode(&function)?],
            )?;
            function
        };
        let next = Revision {
            function: function.id,
            number: function.revision,
            spec: spec.clone(),
            manifest,
            sandbox,
        };
        records::execute(
            &tx,
            PUT_REVISION,
            params![function.id, next.number, records::encode(&next)?],
        )?;
        tx.commit()?;
        Ok(function)
    }

    pub fn renew_function(
        &mut self,
        target: impl Into<Target<FunctionId>>,
        now: UnixMillis,
    ) -> Result<Function> {
        let tx = self.connection.write()?;
        let mut function: Function = named::find_named(&tx, self.scope, target)?;
        if function.state != State::Active {
            return Err(StoreError::conflict("the function is being removed"));
        }

        let Some(lease) = &mut function.lease else {
            return Err(StoreError::conflict(
                "the function has no lease; it stays until someone removes it",
            ));
        };
        lease.expires_at = now.after(lease.length_ms);
        update(&tx, &function)?;
        tx.commit()?;
        Ok(function)
    }

    // Cancels the calls that have yet to finish; results stay until they expire.
    // The name is free at once, while the sandboxes are still stopping.
    pub fn remove_function(
        &mut self,
        target: impl Into<Target<FunctionId>>,
        now: UnixMillis,
    ) -> Result<Function> {
        let tx = self.connection.write()?;
        let mut function: Function = named::find_named(&tx, self.scope, target)?;
        if function.state != State::Active {
            return Ok(function);
        }

        function.state = State::Removing;
        function.schedule = None;
        update(&tx, &function)?;
        calls::cancel_all(&tx, function.id, now)?;
        for runner in runners::list(&tx, function.id)? {
            if runner.live() {
                retire(&tx, &runner)?;
            }
        }

        tx.commit()?;
        Ok(function)
    }

    pub fn finish_function_removal(&mut self, id: FunctionId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut function = find(&tx, id)?;
        if function.state != State::Removing || !runners::list(&tx, id)?.is_empty() {
            return Ok(());
        }

        function.state = State::Removed;
        function.blocked = None;
        update(&tx, &function)?;
        tx.commit()
    }

    pub fn drop_old_revisions(&mut self, function: &Function) -> Result<()> {
        let scope = params![function.id, function.revision];
        if !records::exists(&self.connection, OLD_REVISIONS, scope)? {
            return Ok(());
        }

        let tx = self.connection.write()?;
        if records::execute(&tx, DROP_REVISIONS, scope)? > 0 {
            tx.commit()?;
        }
        Ok(())
    }

    // Sends the call that a schedule makes due. The slot is recorded with it, so
    // a controller that takes over sees it handled.
    pub fn schedule_function(&mut self, id: FunctionId, now: UnixMillis) -> Result<()> {
        let current = find(&self.connection, id)?;
        let Some(state) = &current.schedule else {
            return Ok(());
        };
        if !state.pending && state.next_slot.is_none_or(|slot| !slot.reached_by(now)) {
            return Ok(());
        }

        let tx = self.connection.write()?;
        let mut function = find(&tx, id)?;
        let current = revision(&tx, id, function.revision)?;
        let (Some(schedule), Some(before), State::Active) =
            (&current.spec.schedule, &function.schedule, function.state)
        else {
            return Ok(());
        };
        let mut state = before.clone();
        let unfinished = calls::scheduled(&tx, id)?;
        if let Some(slot) = schedule.slots()?.due(state.last_slot, now) {
            state.last_slot = slot;
            if unfinished.is_empty() || schedule.concurrency != Concurrency::Skip {
                state.pending = true;
            } else {
                state.skipped += 1;
            }
        }

        if state.pending && schedule.concurrency == Concurrency::Replace {
            calls::cancel(&tx, &unfinished, now)?;
        }

        if state.pending && (unfinished.is_empty() || schedule.concurrency == Concurrency::Replace)
        {
            let call = NewCall {
                id: CallId::new(),
                input: Stored {
                    format: schedule.input.format,
                    content: Content::Inline(schedule.input.data.clone()),
                },
            };
            calls::insert(&tx, &function, &call, None, &Sender::Schedule, now)?;
            calls::meter_calls(&tx, &function, 1, now)?;
            state.pending = false;
            state.started += 1;
        }

        state.next_slot = schedule.slots()?.next_after(state.last_slot.max(now));
        if state != *before {
            function.schedule = Some(state);
            update(&tx, &function)?;
            tx.commit()?;
        }
        Ok(())
    }

    pub fn inspect_function(&self, target: impl Into<Target<FunctionId>>) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let function: Function = named::find_named(&tx, self.scope, target)?;
        let runners = runners::list(&tx, function.id)?
            .into_iter()
            .map(|runner| {
                Ok(RunnerInspection {
                    instance: runners::instance(&tx, &runner)?.map(|instance| instance.id),
                    blocked: runners::obstacle(&tx, &runner)?,
                    runner,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Inspection {
            revision: revision(&tx, function.id, function.revision)?,
            counts: counts(&tx, function.id)?,
            runners,
            calls: calls::latest(&tx, function.id)?,
            function,
        })
    }
}
