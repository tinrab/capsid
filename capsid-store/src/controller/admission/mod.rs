use capsid_database::{Result, records, target::Target};
use capsid_model::{
    HookId, Name, RequestId, Valid,
    admission::{
        Admitted, Decision, Hook, HookFailure, HookSpec, MAX_HOOKS, Mode, Operation, Outcome,
        bounded_reason,
    },
    event::Detail,
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, events,
        projects::{self, quota},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const LIST_PROJECT_HOOKS: &str =
    "SELECT record FROM admission_hooks WHERE project = ?1 ORDER BY name";

const LIST_HOOKS: &str = concat!(
    "
    SELECT record FROM admission_hooks
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT_HOOKS: &str = "SELECT COUNT(*) FROM admission_hooks WHERE project = ?1";

const PUT_HOOK: &str = "
    INSERT INTO admission_hooks (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_HOOK: &str = "DELETE FROM admission_hooks WHERE id = ?1";

named::named!(Hook {
    id: HookId,
    resource: Hook,
    table: "admission_hooks"
});

fn put(connection: &Connection, hook: &Hook) -> Result<()> {
    records::execute(
        connection,
        PUT_HOOK,
        params![hook.id, hook.project, hook.name, records::encode(hook)?],
    )?;
    Ok(())
}

// A hook along a request's path, with the path of the project it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathHook {
    pub project: String,

    pub hook: Hook,
}

impl ControllerStore {
    pub fn put_hook(&mut self, name: &Name, spec: Valid<HookSpec>) -> Result<Hook> {
        let project = self.project();
        let tx = self.connection.write()?;
        let current: Option<Hook> = named::get_named(
            &tx,
            Scope::Project(project),
            &Target::Name(name.to_string()),
        )?;
        if current.is_none() {
            quota::admit_counted(&tx, self.home, project, COUNT_HOOKS, MAX_HOOKS, "hooks")?;
        }

        let hook = Hook {
            id: current
                .as_ref()
                .map_or_else(HookId::new, |current| current.id),
            project,
            name: name.clone(),
            spec: spec.into_inner(),
            last_failure: current.and_then(|current| current.last_failure),
        };
        put(&tx, &hook)?;
        tx.commit()?;
        Ok(hook)
    }

    pub fn list_hooks(&self) -> Result<Vec<Hook>> {
        records::list(&self.connection, LIST_HOOKS, [self.scope.glob()])
    }

    pub fn remove_hook(&mut self, target: impl Into<Target<HookId>>) -> Result<Hook> {
        let tx = self.connection.write()?;
        let hook: Hook = named::find_named(&tx, self.scope, target)?;
        records::execute(&tx, DELETE_HOOK, [hook.id])?;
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
            let hooks: Vec<Hook> = records::list(&tx, LIST_PROJECT_HOOKS, [project.id])?;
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
            .map_or_default(|project| project.path))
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
        now: UnixMillis,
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
                now,
            )?;
        }

        for (id, outcome) in outcomes {
            let Decision::Failed { reason, .. } = &outcome.decision else {
                continue;
            };
            if let Some(mut hook) = named::get_id::<Hook>(&tx, id)? {
                hook.last_failure = Some(HookFailure {
                    at: now,
                    reason: bounded_reason(reason),
                });
                put(&tx, &hook)?;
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
            events::admission(&tx, project, request, name, state, details, now)?;
        }

        tx.commit()
    }
}

#[cfg(test)]
mod tests;
