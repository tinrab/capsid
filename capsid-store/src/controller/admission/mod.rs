use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    HookId, ProjectId, RequestId, Validate,
    admission::{
        Admitted, Decision, Hook, HookFailure, HookSpec, MAX_HOOKS, Mode, Operation, Outcome,
        bounded_reason, validate_hook_name,
    },
    event::Detail,
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, events, projects},
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const BY_NAME: &str = "SELECT record FROM admission_hooks WHERE project = ?1 AND name = ?2";

const BY_ID: &str = "SELECT record FROM admission_hooks WHERE id = ?1";

const OF_PROJECT: &str = "SELECT record FROM admission_hooks WHERE project = ?1 ORDER BY name";

const LIST_ADMISSION_HOOKS: &str = concat!(
    "
    SELECT record FROM admission_hooks
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT: &str = "SELECT COUNT(*) FROM admission_hooks WHERE project = ?1";

const PUT_ADMISSION_HOOK: &str = "
    INSERT INTO admission_hooks (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_ADMISSION_HOOK: &str = "DELETE FROM admission_hooks WHERE id = ?1";

fn by_name(connection: &Connection, project: ProjectId, name: &str) -> Result<Hook> {
    records::get(connection, BY_NAME, params![project, name])?
        .ok_or_else(|| StoreError::missing(Resource::Hook, name.to_owned()))
}

// A hook along a request's path, with the path of the project it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathHook {
    pub project: String,

    pub hook: Hook,
}

impl ControllerStore {
    pub fn put_hook(&mut self, name: &str, spec: HookSpec) -> Result<Hook> {
        validate_hook_name(name)?;
        spec.validate()?;
        let project = self.project();
        let tx = self.connection.write()?;
        let current: Option<Hook> = records::get(&tx, BY_NAME, params![project, name])?;
        if current.is_none() {
            records::ensure_capacity(&tx, COUNT, [project], MAX_HOOKS, || {
                StoreError::quota_exceeded(format!("a project has at most {MAX_HOOKS} hooks"))
            })?;
        }

        let hook = Hook {
            id: current
                .as_ref()
                .map_or_else(HookId::new, |current| current.id),
            project,
            name: name.to_owned(),
            spec,
            last_failure: current.and_then(|current| current.last_failure),
        };
        records::execute(
            &tx,
            PUT_ADMISSION_HOOK,
            params![hook.id, project, name, records::encode(&hook)?],
        )?;
        tx.commit()?;
        Ok(hook)
    }

    pub fn list_hooks(&self) -> Result<Vec<Hook>> {
        records::list(&self.connection, LIST_ADMISSION_HOOKS, [self.scope.glob()])
    }

    pub fn remove_hook(&mut self, name: &str) -> Result<Hook> {
        validate_hook_name(name)?;
        let project = self.project();
        let tx = self.connection.write()?;
        let hook = by_name(&tx, project, name)?;
        records::execute(&tx, DELETE_ADMISSION_HOOK, [hook.id])?;
        tx.commit()?;
        Ok(hook)
    }

    // The hooks a request of `operation` in the current project meets, in
    // the order they run: mutating hooks from the project up to the top of
    // the tree, then validating hooks in the same order, so the hooks of the
    // projects above see their tenants' changes and decide last.
    pub fn admission_hooks(&self, operation: Operation) -> Result<Vec<PathHook>> {
        let tx = self.connection.snapshot()?;
        let mut path = projects::path_to(&tx, self.project())?;
        path.reverse();
        let mut along = Vec::new();
        for project in path {
            let hooks: Vec<Hook> = records::list(&tx, OF_PROJECT, [project.id])?;
            along.extend(
                hooks
                    .into_iter()
                    .filter(|hook| hook.spec.operations.contains(&operation))
                    .map(|hook| PathHook {
                        project: project.path.clone(),
                        hook,
                    }),
            );
        }

        let (mutating, validating): (Vec<_>, Vec<_>) = along
            .into_iter()
            .partition(|entry| entry.hook.spec.mode == Mode::Mutate);
        Ok(mutating.into_iter().chain(validating).collect())
    }

    // The path of the current project, as hooks receive it.
    pub fn project_path(&self) -> Result<String> {
        Ok(projects::path_to(&self.connection, self.project())?
            .pop()
            .map(|project| project.path)
            .unwrap_or_default())
    }

    // What hooks admitted under the request ID, if they ran for it.
    pub fn find_admitted(&self, request: RequestId) -> Result<Option<Admitted>> {
        receipts::get(
            &self.connection,
            Scope::Project(self.project()),
            RequestKind::Admission,
            request,
        )
    }

    // Records what the hooks decided for one request: the admitted spec, so a
    // retry replays it; the failures each hook keeps; and an `admission`
    // event when a hook refused, changed, or failed.
    pub fn record_admission(
        &mut self,
        request: RequestId,
        name: Option<String>,
        admitted: Option<&Admitted>,
        outcomes: &[(HookId, Outcome)],
        wall: UnixMillis,
    ) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        if let Some(admitted) = admitted {
            receipts::insert(
                &tx,
                Scope::Project(project),
                RequestKind::Admission,
                request,
                admitted,
            )?;
        }

        for (id, outcome) in outcomes {
            let Decision::Failed { reason, .. } = &outcome.decision else {
                continue;
            };
            let current: Option<Hook> = records::get(&tx, BY_ID, [id])?;
            if let Some(mut hook) = current {
                hook.last_failure = Some(HookFailure {
                    at: wall,
                    reason: bounded_reason(reason),
                });
                records::execute(
                    &tx,
                    PUT_ADMISSION_HOOK,
                    params![hook.id, hook.project, hook.name, records::encode(&hook)?],
                )?;
            }
        }

        let details: Vec<Detail> = outcomes
            .iter()
            .filter(|(_, outcome)| outcome.decision != Decision::Allowed)
            .map(|(_, outcome)| Detail::Admission {
                outcome: outcome.clone(),
            })
            .collect();
        if !details.is_empty() {
            let refused = outcomes.iter().any(|(_, outcome)| {
                matches!(
                    outcome.decision,
                    Decision::Refused { .. } | Decision::Failed { allowed: false, .. }
                )
            });
            let state = if refused { "refused" } else { "admitted" };
            events::admission(&tx, project, request, name, state, details, wall)?;
        }

        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
