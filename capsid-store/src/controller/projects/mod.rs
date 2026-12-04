use capsid_database::{Resource, StoreError, records, target::Target};
use capsid_model::{
    ProjectId,
    project::{CreateRequest, MAX_PROJECTS, PROJECT_NAME, Project, Remaining, UpdateRequest},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::ControllerStore,
    receipts::{self, RequestKind},
};

const BY_ID: &str = "SELECT record FROM projects WHERE id = ?1";

const BY_NAME: &str = "SELECT record FROM projects WHERE name = ?1";

const LIST: &str = "SELECT record FROM projects ORDER BY name";

const INSERT: &str = "INSERT INTO projects (id, name, record) VALUES (?1, ?2, ?3)";

const UPDATE: &str = "UPDATE projects SET record = ?2 WHERE id = ?1";

const DELETE: &str = "DELETE FROM projects WHERE id = ?1";

const COUNT: &str = "SELECT COUNT(*) FROM projects";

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

pub(crate) fn get(connection: &Connection, id: ProjectId) -> Result<Option<Project>, StoreError> {
    if id == ProjectId::DEFAULT {
        return Ok(Some(Project::default_project(UnixMillis::from_ms(0))));
    }
    records::get(connection, BY_ID, [id])
}

pub(crate) fn find(connection: &Connection, id: ProjectId) -> Result<Project, StoreError> {
    get(connection, id)?.ok_or_else(|| StoreError::not_found(Resource::Project, id.to_string()))
}

fn lookup(connection: &Connection, target: &str) -> Result<Project, StoreError> {
    let found = match Target::<ProjectId>::parse(target) {
        Target::Id(id) => get(connection, id)?,
        Target::Name(name) if name == capsid_model::project::DEFAULT => {
            get(connection, ProjectId::DEFAULT)?
        }
        Target::Name(name) => records::get(connection, BY_NAME, [name])?,
    };
    found.ok_or_else(|| StoreError::not_found(Resource::Project, target))
}

impl ControllerStore {
    pub fn find_project(&self, target: &str) -> Result<Project, StoreError> {
        lookup(&self.connection, target)
    }

    pub fn get_project(&self, id: ProjectId) -> Result<Project, StoreError> {
        find(&self.connection, id)
    }

    pub fn list_projects(&self) -> Result<Vec<Project>, StoreError> {
        let mut projects = vec![Project::default_project(UnixMillis::from_ms(0))];
        projects.extend(records::list::<Project>(&self.connection, LIST, [])?);
        Ok(projects)
    }

    pub fn create_project(
        &mut self,
        request: &CreateRequest,
        now: UnixMillis,
    ) -> Result<Project, StoreError> {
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
        target: &str,
        update: &UpdateRequest,
    ) -> Result<Project, StoreError> {
        let tx = self.connection.write()?;
        let mut project = lookup(&tx, target)?;
        if project.is_default() {
            return Err(StoreError::invalid(
                "the default project has no quota or policy to change",
            ));
        }

        update.apply(&mut project)?;
        tx.execute(UPDATE, params![project.id, records::encode(&project)?])?;
        tx.commit()?;
        Ok(project)
    }

    // Removes an empty project and its tokens; otherwise lists what remains.
    pub fn remove_project(&mut self, target: &str) -> Result<Project, StoreError> {
        let tx = self.connection.write()?;
        let project = lookup(&tx, target)?;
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

        super::tokens::remove_project_tokens(&tx, project.id)?;
        tx.execute(DELETE, [project.id])?;
        tx.commit()?;
        Ok(project)
    }

    pub fn project_contents(&self, id: ProjectId) -> Result<Vec<Remaining>, StoreError> {
        remaining(&self.connection, id)
    }
}

fn remaining(connection: &Connection, project: ProjectId) -> Result<Vec<Remaining>, StoreError> {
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
mod usage;

#[cfg(test)]
mod tests;
