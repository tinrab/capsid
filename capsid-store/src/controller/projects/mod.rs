use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    Instance, OperationKind, ProjectId, RequestId,
    project::{
        CreateRequest, MAX_BUDGETS, MAX_PROJECTS, Overrun, PROJECT_NAME, Project, Remaining,
        Skipped, Suspension, Transition, UpdateRequest,
    },
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, access, tokens},
    receipts::{self, RequestKind},
};

const BY_ID: &str = "SELECT record FROM projects WHERE id = ?1";

const BY_NAME: &str = "SELECT record FROM projects WHERE name = ?1";

const LIST: &str = "SELECT record FROM projects ORDER BY name";

const INSERT: &str = "INSERT INTO projects (id, name, record) VALUES (?1, ?2, ?3)";

const UPDATE: &str = "UPDATE projects SET record = ?2 WHERE id = ?1";

const DELETE: &str = "DELETE FROM projects WHERE id = ?1";

const COUNT: &str = "SELECT COUNT(*) FROM projects";

const RUNNING: &str = "
    SELECT record FROM instances
    WHERE project = ?1 AND state <> 'removed'
        AND json_extract(record, '$.desired') = 'running'";

// The tables whose named rows keep a project from being removed.
const CONTENTS: [(&str, &str); 14] = [
    ("instances", "instances"),
    ("workloads", "workloads"),
    ("volumes", "volumes"),
    ("volume backups", "volume_backups"),
    ("checkpoints", "checkpoints"),
    ("templates", "templates"),
    ("pools", "sandbox_pools"),
    ("job groups", "job_groups"),
    ("workspaces", "workspaces"),
    ("ledgers", "ledgers"),
    ("private networks", "private_networks"),
    ("egress policies", "egress_catalog"),
    ("secrets", "managed_secrets"),
    ("runs", "run_intents"),
];

pub(crate) fn get(connection: &Connection, id: ProjectId) -> Result<Option<Project>> {
    if id == ProjectId::DEFAULT {
        return Ok(Some(Project::default_project(UnixMillis::from_ms(0))));
    }
    records::get(connection, BY_ID, [id])
}

pub(crate) fn find(connection: &Connection, id: ProjectId) -> Result<Project> {
    get(connection, id)?.ok_or_else(|| StoreError::not_found(Resource::Project, id.to_string()))
}

fn lookup(connection: &Connection, target: Target<ProjectId>) -> Result<Project> {
    let found = match &target {
        Target::Id(id) => get(connection, *id)?,
        Target::Name(name) if name == capsid_model::project::DEFAULT => {
            get(connection, ProjectId::DEFAULT)?
        }
        Target::Name(name) => records::get(connection, BY_NAME, [name])?,
    };
    found.ok_or_else(|| StoreError::not_found(Resource::Project, target.to_string()))
}

impl ControllerStore {
    pub fn find_project(&self, target: impl Into<Target<ProjectId>>) -> Result<Project> {
        lookup(&self.connection, target.into())
    }

    pub fn get_project(&self, id: ProjectId) -> Result<Project> {
        find(&self.connection, id)
    }

    pub fn list_projects(&self) -> Result<Vec<Project>> {
        let mut projects = vec![Project::default_project(UnixMillis::from_ms(0))];
        projects.extend(records::list::<Project>(&self.connection, LIST, [])?);
        Ok(projects)
    }

    pub fn create_project(&mut self, request: &CreateRequest, now: UnixMillis) -> Result<Project> {
        PROJECT_NAME.validate(&request.name)?;
        let tx = self.connection.write()?;
        if let Some(project) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Project,
            request.request_id,
            |id: ProjectId| Some(id),
        )? {
            let project = find(&tx, project)?;
            if project.name != request.name {
                return Err(RequestKind::Project.reused());
            }
            return Ok(project);
        }

        if request.name == capsid_model::project::DEFAULT
            || records::get::<Project>(&tx, BY_NAME, [&request.name])?.is_some()
        {
            return Err(StoreError::conflict(format!(
                "project {} already exists",
                request.name
            )));
        }

        if request.quota.budgets.len() > MAX_BUDGETS {
            return Err(StoreError::invalid(format!(
                "a project has at most {MAX_BUDGETS} budgets"
            )));
        }

        records::ensure_capacity(
            &tx,
            COUNT,
            [],
            MAX_PROJECTS,
            StoreError::quota_exceeded("the cluster holds the maximum number of projects"),
        )?;
        let project = Project {
            id: ProjectId::new(),
            name: request.name.clone(),
            quota: request.quota.clone(),
            policy: request.policy.clone().unwrap_or_default(),
            labels: request.labels.clone(),
            suspension: None,
            created_at: now,
        };
        tx.execute(
            INSERT,
            params![project.id, project.name, records::encode(&project)?],
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Project,
            request.request_id,
            &project.id,
        )?;
        tx.commit()?;
        Ok(project)
    }

    pub fn update_project(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        update: &UpdateRequest,
    ) -> Result<Project> {
        let tx = self.connection.write()?;
        let mut project = lookup(&tx, target.into())?;
        if project.is_default() {
            return Err(StoreError::invalid(
                "the default project has no quota or policy to change",
            ));
        }

        update.apply(&mut project)?;
        records::update(
            &tx,
            UPDATE,
            params![project.id, records::encode(&project)?],
            Resource::Project,
            project.id,
        )?;
        tx.commit()?;
        Ok(project)
    }

    // Refuses new compute in the project, then stops its running instances
    // one at a time and records them for resume.
    pub fn suspend_project(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        at: UnixMillis,
        reason: Option<String>,
    ) -> Result<Transition> {
        let project = lookup(&self.connection, target.into())?;
        if project.suspension.is_some() {
            return Ok(Transition {
                project,
                changed: Vec::new(),
                skipped: Vec::new(),
            });
        }

        let suspension = |stopped| Suspension {
            at,
            reason: reason.clone(),
            stopped,
        };
        self.set_suspension(project.id, Some(suspension(Vec::new())))?;
        let running: Vec<Instance> = records::list(&self.connection, RUNNING, [project.id])?;
        let (mut stopped, mut changed, mut skipped) = (Vec::new(), Vec::new(), Vec::new());
        for instance in running {
            let name = instance.spec.name.to_string();
            match self.request_operation(instance.id, RequestId::new(), OperationKind::Stop) {
                Ok(_) => {
                    stopped.push(instance.id);
                    changed.push(name);
                }
                Err(error) => skipped.push(Skipped {
                    instance: name,
                    reason: error.to_string(),
                }),
            }
        }

        self.set_suspension(project.id, Some(suspension(stopped)))?;
        Ok(Transition {
            project: find(&self.connection, project.id)?,
            changed,
            skipped,
        })
    }

    // Suspends each project past a budget that stops it.
    pub fn enforce_budgets(&mut self, now: UnixMillis) -> Result<Vec<Transition>> {
        let mut suspended = Vec::new();
        for project in self.list_projects()? {
            if project.suspension.is_some() {
                continue;
            }

            if let Some(budget) = quota::spent(&self.connection, &project, now, Overrun::Stop)? {
                let reason = budget.describe(&project.name);
                suspended.push(self.suspend_project(project.id, now, Some(reason))?);
            }
        }
        Ok(suspended)
    }

    // Sets or clears a project's suspension and returns the project as it was.
    pub fn set_suspension(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        suspension: Option<Suspension>,
    ) -> Result<Project> {
        let tx = self.connection.write()?;
        let mut project = lookup(&tx, target.into())?;
        if project.is_default() {
            return Err(StoreError::invalid(
                "the default project cannot be suspended",
            ));
        }

        let previous = project.clone();
        project.suspension = suspension;
        records::update(
            &tx,
            UPDATE,
            params![project.id, records::encode(&project)?],
            Resource::Project,
            project.id,
        )?;
        tx.commit()?;
        Ok(previous)
    }

    // Removes an empty project and its tokens; otherwise lists what remains.
    pub fn remove_project(&mut self, target: impl Into<Target<ProjectId>>) -> Result<Project> {
        let tx = self.connection.write()?;
        let project = lookup(&tx, target.into())?;
        if project.is_default() {
            return Err(StoreError::invalid("the default project cannot be removed"));
        }

        let remaining = remaining(&tx, project.id)?;
        if !remaining.is_empty() {
            let summary = remaining
                .iter()
                .map(|entry| format!("{} {}", entry.kind, entry.names.join(", ")))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(StoreError::conflict(format!(
                "project {} still holds {summary}",
                project.name
            )));
        }

        tokens::remove_project_tokens(&tx, project.id)?;
        access::remove_project(&tx, project.id)?;
        tx.execute(DELETE, [project.id])?;
        tx.commit()?;
        Ok(project)
    }
}

fn remaining(connection: &Connection, project: ProjectId) -> Result<Vec<Remaining>> {
    let mut found = Vec::new();
    for (kind, table) in CONTENTS {
        let names: Vec<String> = records::values(
            connection,
            &format!(
                "SELECT name FROM {table} WHERE project = ?1 AND name IS NOT NULL ORDER BY name LIMIT 10"
            ),
            [project],
        )?;
        if !names.is_empty() {
            found.push(Remaining {
                kind: kind.to_owned(),
                names,
            });
        }
    }
    Ok(found)
}

pub(crate) mod policy;
pub(crate) mod quota;
pub(crate) mod usage;

#[cfg(test)]
mod tests;
