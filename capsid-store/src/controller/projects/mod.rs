use std::collections::BTreeSet;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    Instance, OperationKind, ProjectId, RequestId, Validate,
    access::{ADMIN, Object, Principal, Relationship, Subject},
    api::Dependents,
    profile::{self, Level, LimitsUpdate, Terms},
    project::{
        CreateRequest, Lineage, MAX_DEPTH, MAX_PROJECTS, PROJECT_KIND, Project, Removal, Skipped,
        Suspension, Transition, UpdateRequest, Usage, path_names,
    },
    time::UnixMillis,
};
use rusqlite::{Connection, params};

pub use budgets::Enforced;
pub(crate) use budgets::Notice;
pub use quota::Spent;

use crate::{
    controller::{ControllerStore, access, edge, oidc, profiles, tokens},
    receipts::{self, RequestKind},
    scope::{Scope, in_projects},
};

const BY_ID: &str = "SELECT record FROM projects WHERE id = ?1";

const BY_PATH: &str = "SELECT record FROM projects WHERE path = ?1";

const ANCESTRY: &str = "SELECT ancestry FROM projects WHERE id = ?1";

const LIST_PROJECTS: &str =
    "SELECT record FROM projects WHERE ?1 IS NULL OR ancestry GLOB ?1 ORDER BY path";

const INSERT_PROJECT: &str = "
    INSERT INTO projects (id, parent, name, path, ancestry, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE_PROJECT: &str = "UPDATE projects SET record = ?2 WHERE id = ?1";

const DELETE_PROJECT: &str = "DELETE FROM projects WHERE id = ?1";

const COUNT: &str = "SELECT COUNT(*) FROM projects";

const SUBTREE: &str = "SELECT record FROM projects WHERE ancestry GLOB ?1 ORDER BY path";

const RUNNING: &str = concat!(
    "
    SELECT record FROM instances
    WHERE ",
    in_projects!("?1"),
    " AND state <> 'removed'
        AND json_extract(record, '$.desired') = 'running'"
);

// What a project still holds, by kind: a query for up to ten live records,
// by name or, for a record without one, by ID.
const CONTENTS: [(&str, &str); 24] = [
    (
        "projects",
        "SELECT name FROM projects WHERE parent = ?1 ORDER BY 1 LIMIT 10",
    ),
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
        "objects",
        "SELECT kind_name FROM (SELECT json_extract(record, '$.kind_name') || '/' || name AS kind_name
        FROM custom_objects WHERE project = ?1) ORDER BY 1 LIMIT 10",
    ),
    (
        "kinds",
        "SELECT name FROM kinds WHERE project = ?1 ORDER BY 1 LIMIT 10",
    ),
    (
        "functions",
        "SELECT name FROM functions
        WHERE project = ?1 AND name IS NOT NULL ORDER BY 1 LIMIT 10",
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
        "buckets",
        "SELECT name FROM buckets WHERE project = ?1 ORDER BY 1 LIMIT 10",
    ),
    (
        "datasets",
        "SELECT name FROM datasets WHERE project = ?1 ORDER BY 1 LIMIT 10",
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
        "routes",
        "SELECT name FROM edge_routes WHERE project = ?1 ORDER BY 1 LIMIT 10",
    ),
    (
        "issuers",
        "SELECT name FROM issuers WHERE project = ?1 ORDER BY 1 LIMIT 10",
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
const LEFTOVERS: [&str; 20] = [
    "DELETE FROM api_keys WHERE project = ?1",
    "DELETE FROM route_passes WHERE project = ?1",
    "DELETE FROM counters WHERE project = ?1",
    "DELETE FROM log_sinks WHERE project = ?1",
    "DELETE FROM prices WHERE project = ?1",
    "DELETE FROM budget_marks WHERE project = ?1",
    "DELETE FROM registry_logins WHERE project = ?1",
    "DELETE FROM admission_hooks WHERE project = ?1",
    "DELETE FROM credentials WHERE project = ?1",
    "DELETE FROM function_call_steps
        WHERE call IN (SELECT id FROM function_calls WHERE project = ?1)",
    "DELETE FROM function_call_messages
        WHERE call IN (SELECT id FROM function_calls WHERE project = ?1)",
    "DELETE FROM function_calls WHERE project = ?1",
    "DELETE FROM bundles WHERE project = ?1",
    "DELETE FROM checkpoint_keys WHERE project = ?1",
    "DELETE FROM checkpoint_volume_keys
        WHERE checkpoint IN (SELECT id FROM checkpoints WHERE project = ?1)",
    "DELETE FROM volume_keys WHERE project = ?1",
    "DELETE FROM ledger_keys WHERE project = ?1",
    "DELETE FROM project_keys WHERE project = ?1",
    "DELETE FROM owned WHERE project = ?1",
    "DELETE FROM faults WHERE project = ?1",
];

// Deepest first, so that one pass deletes a purged subtree from the bottom up.
const REMOVING: &str = "
    SELECT record FROM projects WHERE json_extract(record, '$.removal') IS NOT NULL
    ORDER BY path DESC";

pub(crate) fn get(connection: &Connection, id: ProjectId) -> Result<Option<Project>> {
    records::get(connection, BY_ID, [id])
}

// A project that a request may change: the default project is refused with
// `refusal`, since its settings are fixed.
fn find_mutable(connection: &Connection, id: ProjectId, refusal: &'static str) -> Result<Project> {
    let project = find(connection, id)?;
    if project.is_default() {
        return Err(StoreError::invalid(refusal));
    }
    Ok(project)
}

pub(crate) fn find(connection: &Connection, id: ProjectId) -> Result<Project> {
    get(connection, id)?.ok_or_else(|| StoreError::missing(Resource::Project, id.to_string()))
}

// The `default` project, which every cluster has from its first leader.
pub(crate) fn insert_default(connection: &Connection) -> Result<()> {
    insert(
        connection,
        &Project::default_project(UnixMillis::from_ms(0)),
    )
}

// The `owner` column of profiles and roles: a project's ID, or empty for the
// cluster.
pub(crate) fn owner_column(owner: Option<ProjectId>) -> String {
    owner.map_or_default(|owner| owner.to_string())
}

fn insert(connection: &Connection, project: &Project) -> Result<()> {
    let parent = match project.parent {
        Some(parent) => ancestry(connection, parent)?,
        None => "/".to_owned(),
    };
    records::execute(
        connection,
        INSERT_PROJECT,
        params![
            project.id,
            project.parent.map_or_default(|parent| parent.to_string()),
            project.name,
            project.path,
            format!("{parent}{}/", project.id),
            records::encode(project)?
        ],
    )?;
    Ok(())
}

// The IDs from the top down to the project, each followed by `/`.
pub(crate) fn ancestry(connection: &Connection, project: ProjectId) -> Result<String> {
    records::value(connection, ANCESTRY, [project])?
        .ok_or_else(|| StoreError::missing(Resource::Project, project.to_string()))
}

// The IDs of the project's ancestors from the top down, then its own.
pub(crate) fn path_ids(connection: &Connection, project: ProjectId) -> Result<Vec<ProjectId>> {
    ancestry(connection, project)?
        .split('/')
        .filter(|id| !id.is_empty())
        .map(|id| {
            id.parse()
                .map_err(|_| StoreError::corrupt("stored project ancestry does not parse"))
        })
        .collect()
}

// Whether no project above this one is suspended or being purged.
fn parents_open(connection: &Connection, project: ProjectId) -> Result<bool> {
    let path = path_to(connection, project)?;
    Ok(path
        .iter()
        .filter(|above| above.id != project)
        .all(|above| above.suspension.is_none() && above.removal.is_none()))
}

// The project's ancestors from the top down, then the project.
pub(crate) fn path_to(connection: &Connection, project: ProjectId) -> Result<Vec<Project>> {
    path_ids(connection, project)?
        .into_iter()
        .map(|id| find(connection, id))
        .collect()
}

// Whether a record of `project` is in `scope`.
pub(crate) fn visible(connection: &Connection, scope: Scope, project: ProjectId) -> Result<bool> {
    match scope {
        Scope::All => Ok(true),
        Scope::Project(scope) => Ok(scope == project),
        Scope::Subtree(scope) => within(connection, project, scope),
    }
}

// Whether `project` is `root` or below it.
pub(crate) fn within(connection: &Connection, project: ProjectId, root: ProjectId) -> Result<bool> {
    Ok(ancestry(connection, project)?.contains(&format!("/{root}/")))
}

// `path` as a caller whose own project has `home` as its path sees it, or
// `None` when it is above or beside that project.
pub(crate) fn shown(path: &str, home: Option<&str>) -> Option<String> {
    let Some(home) = home else {
        return Some(path.to_owned());
    };

    let below = path == home || path.starts_with(&format!("{home}/"));
    let prefix = home.rfind('/').map_or(0, |slash| slash + 1);
    below.then(|| path[prefix..].to_owned())
}

// The full path of `path`, which a caller whose own project has `home` as its
// path names from there: the inverse of `shown`.
fn full(path: &str, home: Option<&str>) -> String {
    match home.and_then(|home| home.rsplit_once('/')) {
        Some((above, _)) => format!("{above}/{path}"),
        None => path.to_owned(),
    }
}

// What applies to the project: every level from the top down, each its
// profile and its restriction, with paths as `home`'s caller sees them.
fn terms_seen(connection: &Connection, project: ProjectId, home: Option<&str>) -> Result<Terms> {
    let path = path_to(connection, project)?;
    let mut levels = Vec::with_capacity(path.len());
    for level in &path {
        let profile = level
            .profile
            .as_deref()
            .map(|name| profiles::find(connection, level.parent, name))
            .transpose()?;
        levels.push(Level {
            project: level.id,
            path: shown(&level.path, home),
            profile,
            restriction: level.restriction.clone(),
        });
    }

    let project = levels
        .last()
        .and_then(|level| level.path.clone())
        .unwrap_or_default();
    Ok(Terms { project, levels })
}

// What applies to the project, as the controller sees it.
pub(crate) fn terms(connection: &Connection, project: ProjectId) -> Result<Terms> {
    terms_seen(connection, project, None)
}

// What applies to the project, as a caller whose own project is `home` sees
// it.
pub(crate) fn terms_for(
    connection: &Connection,
    project: ProjectId,
    home: Option<ProjectId>,
) -> Result<Terms> {
    let home = home
        .map(|home| find(connection, home).map(|project| project.path))
        .transpose()?;
    terms_seen(connection, project, home.as_deref())
}

pub(crate) fn in_scope(connection: &Connection, scope: Scope) -> Result<Vec<Project>> {
    records::list(connection, LIST_PROJECTS, [scope.glob()])
}

impl ControllerStore {
    // The path of the caller's own project, from which it names projects.
    pub(crate) fn home_path(&self) -> Result<Option<String>> {
        self.home
            .map(|home| find(&self.connection, home).map(|project| project.path))
            .transpose()
    }

    // The project as the caller sees it: its path starts at the caller's
    // own project.
    pub fn present(&self, mut project: Project) -> Result<Project> {
        let home = self.home_path()?;
        project.path =
            shown(&project.path, home.as_deref()).unwrap_or_else(|| project.name.clone());
        if self.home == Some(project.id) {
            project.parent = None;
        }
        Ok(project)
    }

    // A project by ID, or by path from the caller's own project; never one
    // above or beside it.
    fn lookup(&self, target: Target<ProjectId>) -> Result<Project> {
        let home = self.home_path()?;
        let found = match &target {
            Target::Id(id) => get(&self.connection, *id)?,
            Target::Name(path) => {
                records::get(&self.connection, BY_PATH, [full(path, home.as_deref())])?
            }
        };
        found
            .filter(|project| shown(&project.path, home.as_deref()).is_some())
            .ok_or_else(|| StoreError::missing(Resource::Project, target.to_string()))
    }

    pub fn find_project(&self, target: impl Into<Target<ProjectId>>) -> Result<Project> {
        let project = self.lookup(target.into())?;
        self.present(project)
    }

    // The project and the projects above it, for finding what they share.
    pub fn lineage(&self, project: ProjectId) -> Result<Lineage> {
        Ok(Lineage::create(path_ids(&self.connection, project)?)?)
    }

    // The project's parent, which `present` hides from a caller whose own
    // project it is.
    pub fn parent_of(&self, project: ProjectId) -> Result<Option<ProjectId>> {
        Ok(find(&self.connection, project)?.parent)
    }

    // What applies in the project, with levels above the caller's own
    // project unnamed.
    pub fn project_terms(&self, target: impl Into<Target<ProjectId>>) -> Result<Terms> {
        let project = self.lookup(target.into())?;
        terms_for(&self.connection, project.id, self.home)
    }

    // The projects the caller can name: its own project and everything below,
    // or every project for root and tokens on the cluster.
    pub fn list_projects(&self) -> Result<Vec<Project>> {
        let scope = self.home.map_or(Scope::All, Scope::Subtree);
        in_scope(&self.connection, scope)?
            .into_iter()
            .map(|project| self.present(project))
            .collect()
    }

    // Creates a project at `request.path` from the caller's own project; at
    // the top of the tree only for a caller on the cluster.
    pub fn create_project(&mut self, request: &CreateRequest, now: UnixMillis) -> Result<Project> {
        self.insert_project(request, now, None, None)
    }

    // Creates a project that records `created_by`; with an `owner`, as
    // `project.act` does, the controller writes its admin grant with the
    // project.
    pub fn create_project_by(
        &mut self,
        request: &CreateRequest,
        now: UnixMillis,
        created_by: &Principal,
        owner: Option<&Subject>,
    ) -> Result<Project> {
        self.insert_project(request, now, Some(created_by), owner)
    }

    fn insert_project(
        &mut self,
        request: &CreateRequest,
        now: UnixMillis,
        created_by: Option<&Principal>,
        owner: Option<&Subject>,
    ) -> Result<Project> {
        let names = path_names(&request.path)?;
        if let Some(kind) = &request.kind {
            PROJECT_KIND.validate(kind)?;
        }

        let home = self.home_path()?;
        let (name, parents) = names
            .split_last()
            .ok_or_else(|| StoreError::invalid("a project path names at least one project"))?;
        let parent = match parents {
            [] if home.is_some() => {
                return Err(StoreError::denied(
                    "only a caller on the cluster creates a project at the top; name a parent below your own project",
                ));
            }
            [] => None,
            parents => Some(self.lookup(Target::Name(parents.join("/")))?),
        };
        let tx = self.connection.write()?;
        if let Some(project) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Project,
            request.request_id,
            |id: ProjectId| Some(id),
        )? {
            let project = find(&tx, project)?;
            if shown(&project.path, home.as_deref()).as_deref() != Some(&request.path) {
                return Err(RequestKind::Project.reused());
            }

            drop(tx);
            return self.present(project);
        }

        let path = match &parent {
            Some(parent) => format!("{}/{name}", parent.path),
            None => (*name).to_owned(),
        };
        if path.split('/').count() > MAX_DEPTH {
            return Err(StoreError::invalid(format!(
                "a project is at most {MAX_DEPTH} levels deep"
            )));
        }

        if records::get::<Project>(&tx, BY_PATH, [&path])?.is_some() {
            return Err(StoreError::conflict(format!(
                "project {} already exists",
                request.path
            )));
        }

        let parent_id = parent.as_ref().map(|parent| parent.id);
        let profile = match (&request.profile, parent_id) {
            (Some(profile), _) => Some(profile.clone()),
            (None, None) => Some(profile::DEFAULT.to_owned()),
            (None, Some(_)) => None,
        };
        if let Some(profile) = &profile {
            profiles::find(&tx, parent_id, profile)?;
        }

        records::ensure_capacity(&tx, COUNT, [], MAX_PROJECTS, || {
            StoreError::quota_exceeded("the cluster holds the maximum number of projects")
        })?;
        if let Some(parent) = parent_id {
            quota::admit(
                &tx,
                self.home,
                parent,
                &Usage {
                    projects: 1,
                    ..Usage::default()
                },
            )?;
        }

        let project = Project {
            id: ProjectId::new(),
            name: (*name).to_owned(),
            path,
            parent: parent_id,
            kind: request.kind.clone(),
            profile,
            restriction: profile::Restriction::default(),
            domains: BTreeSet::new(),
            labels: request.labels.clone(),
            suspension: None,
            removal: None,
            script_host: Default::default(),
            created_by: created_by.cloned(),
            created_at: now,
        };
        insert(&tx, &project)?;
        if let (Some(subject), Some(created_by)) = (owner, created_by) {
            access::insert(
                &tx,
                &Relationship {
                    object: Object::project(project.id),
                    project: Some(project.id),
                    object_name: Some(project.path.clone()),
                    role: ADMIN.to_owned(),
                    subject: subject.clone(),
                    subject_name: None,
                    created_at: now,
                    created_by: created_by.clone(),
                    expires_at: None,
                },
                now,
            )?;
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Project,
            request.request_id,
            &project.id,
            now,
        )?;
        tx.commit()?;
        self.present(project)
    }

    pub fn update_project(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        update: &UpdateRequest,
    ) -> Result<Project> {
        let id = self.lookup(target.into())?.id;
        let tx = self.connection.write()?;
        let mut project = find_mutable(
            &tx,
            id,
            "the default project keeps the unrestricted profile and has no labels",
        )?;

        match &update.profile {
            Some(Some(profile)) => {
                profiles::find(&tx, project.parent, profile)?;
            }
            Some(None) if project.parent.is_none() => {
                return Err(StoreError::invalid(
                    "a project at the top names a profile of the cluster",
                ));
            }
            _ => {}
        }

        update.apply(&mut project)?;
        records::update(
            &tx,
            UPDATE_PROJECT,
            params![project.id, records::encode(&project)?],
            Resource::Project,
            project.id,
        )?;
        edge::change_domains(&tx, &project, &update.domains)?;
        tx.commit()?;
        self.present(project)
    }

    // Changes the selected project's restriction, which can only lower what
    // its profile allows.
    pub fn restrict_project(&mut self, update: &LimitsUpdate) -> Result<Project> {
        let project = self.project();
        let tx = self.connection.write()?;
        let mut project = find_mutable(
            &tx,
            project,
            "the default project has no restriction; restrict a project of its own",
        )?;

        let restriction = &mut project.restriction;
        update.apply(&mut restriction.quota, &mut restriction.ceilings)?;
        restriction.validate()?;
        save(&tx, &project)?;
        tx.commit()?;
        self.present(project)
    }

    // Refuses new compute in the project and every project below it, then
    // stops their running instances one at a time and records them for
    // resume.
    pub fn suspend_project(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        at: UnixMillis,
        spent: Option<Spent>,
    ) -> Result<Transition> {
        let project = self.lookup(target.into())?;
        if project.suspension.is_some() {
            return Ok(Transition::unchanged(self.present(project)?));
        }

        let scope = self.scope;
        self.scope = Scope::Subtree(project.id);
        let suspended = self.stop_subtree(&project, at, spent);
        self.scope = scope;
        suspended
    }

    fn stop_subtree(
        &mut self,
        project: &Project,
        at: UnixMillis,
        spent: Option<Spent>,
    ) -> Result<Transition> {
        let suspension = |stopped| Suspension {
            at,
            reason: spent.as_ref().map(|spent| spent.reason.clone()),
            until: spent.as_ref().map(|spent| spent.until),
            stopped,
        };
        self.set_suspension(project.id, Some(suspension(Vec::new())))?;
        let running: Vec<Instance> = records::list(
            &self.connection,
            RUNNING,
            [Scope::Subtree(project.id).glob()],
        )?;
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
            project: self.present(find(&self.connection, project.id)?)?,
            changed,
            skipped,
        })
    }

    // Sets or clears a project's suspension and returns the project as it was.
    pub fn set_suspension(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        suspension: Option<Suspension>,
    ) -> Result<Project> {
        let id = self.lookup(target.into())?.id;
        let tx = self.connection.write()?;
        let mut project = find_mutable(&tx, id, "the default project cannot be suspended")?;

        quota::check_removal(&project)?;

        let previous = project.clone();
        project.suspension = suspension;
        records::update(
            &tx,
            UPDATE_PROJECT,
            params![project.id, records::encode(&project)?],
            Resource::Project,
            project.id,
        )?;
        tx.commit()?;
        Ok(previous)
    }

    // Removes an empty project and its tokens; otherwise lists what remains.
    pub fn remove_project(&mut self, target: impl Into<Target<ProjectId>>) -> Result<Project> {
        let id = self.lookup(target.into())?.id;
        let tx = self.connection.write()?;
        let project = find_mutable(&tx, id, "the default project cannot be removed")?;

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
        self.present(project)
    }

    // Starts removing the project and everything in it. The controller
    // leader finishes it with `advance_project_removals`.
    pub fn begin_project_removal(
        &mut self,
        target: impl Into<Target<ProjectId>>,
        request_id: RequestId,
        now: UnixMillis,
    ) -> Result<Project> {
        let id = self.lookup(target.into())?.id;
        let tx = self.connection.write()?;
        let project = find_mutable(&tx, id, "the default project cannot be removed")?;

        if project.removal.is_some() {
            drop(tx);
            return self.present(project);
        }

        // The projects below go first: a project is deleted once it holds
        // nothing, its children included.
        let removal = Removal {
            request_id,
            started_at: now,
            blocked: None,
        };
        let subtree: Vec<Project> =
            records::list(&tx, SUBTREE, [Scope::Subtree(project.id).glob()])?;
        for mut below in subtree {
            if below.removal.is_none() {
                below.removal = Some(removal.clone());
                save(&tx, &below)?;
            }
        }

        let project = find(&tx, id)?;
        tx.commit()?;
        self.present(project)
    }

    pub fn list_removing_projects(&self) -> Result<Vec<Project>> {
        records::list(&self.connection, REMOVING, [])
    }
}

pub(crate) fn save(connection: &Connection, project: &Project) -> Result<()> {
    records::update(
        connection,
        UPDATE_PROJECT,
        params![project.id, records::encode(project)?],
        Resource::Project,
        project.id,
    )
}

// Deletes an empty project with its tokens, relationships, and leftovers.
fn delete(connection: &Connection, project: ProjectId) -> Result<()> {
    tokens::remove_project_tokens(connection, project)?;
    oidc::remove_project_providers(connection, project)?;
    access::remove_project(connection, project)?;
    profiles::remove_owned(connection, project)?;
    for sql in LEFTOVERS {
        records::execute(connection, sql, [project])?;
    }

    records::execute(connection, DELETE_PROJECT, [project])?;
    Ok(())
}

fn describe(remaining: &[Dependents]) -> String {
    remaining
        .iter()
        .map(|entry| format!("{} {}", entry.kind, entry.names.join(", ")))
        .collect::<Vec<_>>()
        .join("; ")
}

fn remaining(connection: &Connection, project: ProjectId) -> Result<Vec<Dependents>> {
    let mut found = Vec::new();
    for (kind, query) in CONTENTS {
        let names: Vec<String> = records::values(connection, query, [project])?;
        if !names.is_empty() {
            found.push(Dependents {
                kind: kind.to_owned(),
                names,
            });
        }
    }
    Ok(found)
}

mod budgets;
pub(crate) mod policy;
mod purge;
pub(crate) mod quota;
pub(crate) mod usage;

#[cfg(test)]
mod tests;
