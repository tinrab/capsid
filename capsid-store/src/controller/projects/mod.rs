use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    Instance, OperationKind, ProjectId, RequestId,
    profile::{self, LimitsUpdate, Terms},
    project::{
        CreateRequest, MAX_PROJECTS, Overrun, PROJECT_NAME, Project, Remaining, Removal, Skipped,
        Suspension, Transition, UpdateRequest,
    },
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, access, profiles, tokens},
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

// What a project still holds, by kind: a query for up to ten live records,
// by name or, for a record without one, by ID.
const CONTENTS: [(&str, &str); 17] = [
    (
        "instances",
        "SELECT COALESCE(name, id) FROM instances
        WHERE project = ?1 AND state <> 'removed' ORDER BY 1 LIMIT 10",
    ),
    (
        "workloads",
        "SELECT COALESCE(name, id) FROM workloads
        WHERE project = ?1 AND state <> 'removed' ORDER BY 1 LIMIT 10",
    ),
    (
        "volumes",
        "SELECT COALESCE(name, id) FROM volumes
        WHERE project = ?1 AND state <> 'removed' ORDER BY 1 LIMIT 10",
    ),
    (
        "volume backups",
        "SELECT COALESCE(name, id) FROM volume_backups
        WHERE project = ?1 ORDER BY 1 LIMIT 10",
    ),
    (
        "checkpoints",
        "SELECT COALESCE(name, id) FROM checkpoints
        WHERE project = ?1 AND state <> 'deleted' ORDER BY 1 LIMIT 10",
    ),
    (
        "templates",
        "SELECT COALESCE(name, id) FROM templates
        WHERE project = ?1 AND state <> 'deleted' ORDER BY 1 LIMIT 10",
    ),
    (
        "durable classes",
        "SELECT name FROM durable_classes
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "scripts",
        "SELECT name FROM scripts
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "durable sandboxes",
        "SELECT key FROM durables
        WHERE project = ?1 AND key IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "pools",
        "SELECT name FROM sandbox_pools
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "job groups",
        "SELECT name FROM job_groups
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "workspaces",
        "SELECT COALESCE(name, id) FROM workspaces
        WHERE project = ?1 AND state <> 'removed' ORDER BY 1 LIMIT 10",
    ),
    (
        "ledgers",
        "SELECT name FROM ledgers
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "private networks",
        "SELECT name FROM private_networks
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "egress policies",
        "SELECT name FROM egress_catalog
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
    (
        "secrets",
        "SELECT name FROM managed_secrets
        WHERE project = ?1 ORDER BY 1 LIMIT 10",
    ),
    // A run keeps its name only while it is pending.
    (
        "runs",
        "SELECT name FROM run_intents
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
    ),
];

// What a project keeps that is not a record of its own, deleted with it.
const LEFTOVERS: [&str; 3] = [
    "DELETE FROM registry_logins WHERE project = ?1",
    "DELETE FROM bundles WHERE project = ?1",
    "DELETE FROM prepared_images WHERE project = ?1",
];

const REMOVING: &str =
    "SELECT record FROM projects WHERE json_extract(record, '$.removal') IS NOT NULL ORDER BY name";

pub(crate) fn get(connection: &Connection, id: ProjectId) -> Result<Option<Project>> {
    if id == ProjectId::DEFAULT {
        return Ok(Some(Project::default_project(UnixMillis::from_ms(0))));
    }
    records::get(connection, BY_ID, [id])
}

pub(crate) fn find(connection: &Connection, id: ProjectId) -> Result<Project> {
    get(connection, id)?.ok_or_else(|| StoreError::not_found(Resource::Project, id.to_string()))
}

// What applies to the project: its profile with its restriction.
pub(crate) fn terms(connection: &Connection, project: ProjectId) -> Result<Terms> {
    terms_of(connection, &find(connection, project)?)
}

pub(crate) fn terms_of(connection: &Connection, project: &Project) -> Result<Terms> {
    Ok(project.terms(profiles::find(connection, &project.profile)?))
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

    pub fn project_terms(&self, target: impl Into<Target<ProjectId>>) -> Result<Terms> {
        terms_of(&self.connection, &lookup(&self.connection, target.into())?)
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

        let profile = request.profile.as_deref().unwrap_or(profile::DEFAULT);
        profiles::find(&tx, profile)?;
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
            profile: profile.to_owned(),
            restriction: profile::Restriction::default(),
            labels: request.labels.clone(),
            suspension: None,
            removal: None,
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
                "the default project keeps the unrestricted profile and has no labels",
            ));
        }

        if let Some(profile) = &update.profile {
            profiles::find(&tx, profile)?;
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

    // Changes the selected project's restriction, which can only lower what
    // its profile allows.
    pub fn restrict_project(&mut self, update: &LimitsUpdate) -> Result<Project> {
        let project = self.project();
        let tx = self.connection.write()?;
        let mut project = find(&tx, project)?;
        if project.is_default() {
            return Err(StoreError::invalid(
                "the default project has no restriction; restrict a project of its own",
            ));
        }

        let restriction = &mut project.restriction;
        update.apply(&mut restriction.quota, &mut restriction.ceilings)?;
        restriction.validate()?;
        save(&tx, &project)?;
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
            return Ok(Transition::unchanged(project));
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
            if project.suspension.is_some() || project.removal.is_some() {
                continue;
            }

            let terms = terms_of(&self.connection, &project)?;
            let every_meter = |_| true;
            if let Some(reason) = quota::spent(
                &self.connection,
                project.id,
                &terms,
                Overrun::Stop,
                every_meter,
            )? {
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

        quota::check_removal(&project)?;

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

        quota::check_removal(&project)?;

        let remaining = remaining(&tx, project.id)?;
        if !remaining.is_empty() {
            return Err(StoreError::conflict(format!(
                "project {} still holds {}; remove them or purge the project",
                project.name,
                describe(&remaining)
            )));
        }

        delete(&tx, project.id)?;
        tx.commit()?;
        Ok(project)
    }

    // Starts removing the project and everything in it. The controller
    // leader finishes it with `advance_project_removals`.
    pub fn begin_project_removal(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        request_id: RequestId,
        now: UnixMillis,
    ) -> Result<Project> {
        let tx = self.connection.write()?;
        let mut project = lookup(&tx, target.into())?;
        if project.is_default() {
            return Err(StoreError::invalid("the default project cannot be removed"));
        }

        if project.removal.is_some() {
            return Ok(project);
        }

        project.removal = Some(Removal {
            request_id,
            started_at: now,
            blocked: None,
        });
        save(&tx, &project)?;
        tx.commit()?;
        Ok(project)
    }

    pub fn list_removing_projects(&self) -> Result<Vec<Project>> {
        records::list(&self.connection, REMOVING, [])
    }
}

fn save(connection: &Connection, project: &Project) -> Result<()> {
    records::update(
        connection,
        UPDATE,
        params![project.id, records::encode(project)?],
        Resource::Project,
        project.id,
    )
}

// Deletes an empty project with its tokens, relationships, and leftovers.
fn delete(connection: &Connection, project: ProjectId) -> Result<()> {
    tokens::remove_project_tokens(connection, project)?;
    access::remove_project(connection, project)?;
    for sql in LEFTOVERS {
        connection.prepare_cached(sql)?.execute([project])?;
    }

    connection.execute(DELETE, [project])?;
    Ok(())
}

fn describe(remaining: &[Remaining]) -> String {
    remaining
        .iter()
        .map(|entry| format!("{} {}", entry.kind, entry.names.join(", ")))
        .collect::<Vec<_>>()
        .join("; ")
}

fn remaining(connection: &Connection, project: ProjectId) -> Result<Vec<Remaining>> {
    let mut found = Vec::new();
    for (kind, query) in CONTENTS {
        let names: Vec<String> = records::values(connection, query, [project])?;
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
mod purge;
pub(crate) mod quota;
pub(crate) mod usage;

#[cfg(test)]
mod tests;
