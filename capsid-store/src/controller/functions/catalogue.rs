use capsid_authority::Changed;
use capsid_core::range;
use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    CallId, FunctionId, InstanceSpec, ObservedState, RequestId, Validate,
    function::{
        Content, Counts, DeployRequest, Function, Inspection, KEPT_REVISIONS, Lease, MAX_SANDBOXES,
        NewCall, Pace, Parameters, Revision, RunnerInspection, RunnerState, ScaleRequest, Spec,
        State, Stored, Summary,
    },
    job::schedule::{self, Concurrency},
    project::Limit,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, bundles, datasets, egress, events,
        functions::{
            calls::{self, Sender},
            find, find_callable, retire, revision, runners, update,
        },
        projects::{policy, quota, terms_for},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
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

// Revisions too old for a rollback that no call waits for and no sandbox runs.
const DROP_REVISIONS: &str = "
    DELETE FROM function_revisions
    WHERE function = ?1 AND number < ?2
        AND NOT EXISTS (
            SELECT 1 FROM function_calls c
            WHERE c.function = ?1 AND c.revision = function_revisions.number
                AND c.state IN ('queued', 'running'))
        AND NOT EXISTS (
            SELECT 1 FROM function_runners r
            WHERE r.function = ?1 AND r.revision = function_revisions.number)";

const OLD_REVISIONS: &str = "
    SELECT EXISTS(SELECT 1 FROM function_revisions WHERE function = ?1 AND number < ?2)";

const PREVIOUS: &str =
    "SELECT MAX(number) FROM function_revisions WHERE function = ?1 AND number < ?2";

const ALL_REVISIONS: &str = "SELECT record FROM function_revisions";

// The receipt of a rollback.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rollback {
    target: String,

    function: FunctionId,

    revision: Option<u32>,
}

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
        && old.spec.setup_timeout_ms == spec.setup_timeout_ms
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

pub(crate) fn in_scope(connection: &Connection, scope: Scope) -> Result<Vec<Function>> {
    records::list(connection, LIST, [scope.glob()])
}

impl ControllerStore {
    pub fn list_functions(&self) -> Result<Vec<Function>> {
        in_scope(&self.connection, self.scope)
    }

    pub fn summarize_functions(&self) -> Result<Vec<Summary>> {
        let tx = self.connection.snapshot()?;
        in_scope(&tx, self.scope)?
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
        sandbox.process.snapshot = spec.snapshot;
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
            function.warm = spec.warm;
            function.max_sandboxes = spec.max_sandboxes;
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
                warm: spec.warm,
                max_sandboxes: spec.max_sandboxes,
                pace: Pace::default(),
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
            events::record(&tx, None, &function, now)?;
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

    // Changes how many sandboxes a function has without a new revision. The next
    // deploy sets both again.
    pub fn scale_function(
        &mut self,
        target: impl Into<Target<FunctionId>>,
        request: &ScaleRequest,
    ) -> Result<Function> {
        let tx = self.connection.write()?;
        let mut function: Function = named::find_named(&tx, self.scope, target)?;
        if function.state != State::Active {
            return Err(StoreError::conflict("the function is being removed"));
        }

        function.max_sandboxes = request.max_sandboxes.unwrap_or(function.max_sandboxes);
        function.warm = request.warm.unwrap_or(function.warm);
        range::check("max_sandboxes", function.max_sandboxes, 1..=MAX_SANDBOXES)?;
        range::check("warm", function.warm, 0..=function.max_sandboxes)?;
        terms_for(&tx, function.project, self.home)?
            .check_function_scale(function.warm, function.max_sandboxes)?;
        update(&tx, &function)?;
        tx.commit()?;
        Ok(function)
    }

    // Deploys an earlier revision again, as a new one.
    pub fn rollback_function(
        &mut self,
        request: RequestId,
        target: impl Into<Target<FunctionId>>,
        number: Option<u32>,
        now: UnixMillis,
    ) -> Result<Function> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Function,
            request,
            |old: Rollback| {
                (old.revision == number && target.matches(&old.function, &old.target))
                    .then_some(old.function)
            },
        )?;
        if let Some(function) = replayed {
            return named::find_named(&tx, self.scope, function);
        }

        let mut function: Function = named::find_named(&tx, self.scope, &target)?;
        if function.state != State::Active {
            return Err(StoreError::conflict("the function is being removed"));
        }

        let before = match number {
            Some(number) => Some(number),
            None => records::one(&tx, PREVIOUS, params![function.id, function.revision])?,
        };
        let before = before
            .filter(|number| *number != function.revision)
            .ok_or_else(|| StoreError::conflict("the function has no earlier revision"))?;
        let current = revision(&tx, function.id, function.revision)?;
        let mut next = revision(&tx, function.id, before)?;
        policy::check(&tx, self.home, function.project, &next.sandbox)?;
        terms_for(&tx, function.project, self.home)?.check_function(&next.spec)?;
        function.schedule = scheduled(&next.spec, Some((&current.spec, &function)), now)?;
        function.revision = function
            .revision
            .checked_add(1)
            .ok_or_else(|| StoreError::conflict("the function was deployed too often"))?;
        function.shared = next.spec.shared;
        function.warm = next.spec.warm;
        function.max_sandboxes = next.spec.max_sandboxes;
        function.pace = Pace::default();
        function.failures = 0;
        function.retry_at = None;
        function.blocked = None;
        next.number = function.revision;
        records::execute(
            &tx,
            PUT_REVISION,
            params![function.id, next.number, records::encode(&next)?],
        )?;
        update(&tx, &function)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Function,
            request,
            &Rollback {
                target: target.to_string(),
                function: function.id,
                revision: number,
            },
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
        let oldest = function.revision.saturating_sub(KEPT_REVISIONS);
        let scope = params![function.id, oldest];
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
                parameters: Parameters::default(),
                stream: false,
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
                let instance = runners::instance(&tx, &runner)?;
                let waiting = match &instance {
                    _ if runner.state != RunnerState::Starting => None,
                    None => runners::obstacle(&tx, &runner)?,
                    Some(instance) => Some(match &instance.observed {
                        ObservedState::Pending {
                            reason: Some(reason),
                            ..
                        } => reason.to_string(),
                        ObservedState::Pending { stage, .. } => {
                            format!("a sandbox is starting: {stage}")
                        }
                        _ => "a sandbox is being set up".to_owned(),
                    }),
                };
                Ok(RunnerInspection {
                    instance: instance.map(|instance| instance.id),
                    waiting,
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
