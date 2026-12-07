use std::collections::{BTreeMap, BTreeSet};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{
        Action, ActionPattern, MAX_ROLES, Object, ObjectKind, ObjectTarget, Relationship, Role,
        Subject, SubjectTarget, Verb,
    },
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, projects},
    receipts::{self, RequestKind},
};

// The relationships the cluster holds, across every project.
const MAX_RELATIONSHIPS: u64 = 16_384;

// Expired and orphaned relationships one write removes.
const PRUNE_BATCH: u32 = 64;

const HELD: &str = "
    SELECT record FROM relationships
    WHERE subject_kind = ?1 AND subject_id = ?2 AND (expires_at IS NULL OR expires_at > ?3)";

const ON_OBJECT: &str = "
    SELECT record FROM relationships
    WHERE object_kind = ?1 AND object_id = ?2 AND (expires_at IS NULL OR expires_at > ?3)
    ORDER BY role, subject_id";

const IN_PROJECT: &str = "
    SELECT record FROM relationships
    WHERE (?1 IS NULL OR project = ?1) AND (expires_at IS NULL OR expires_at > ?2)
    ORDER BY object_kind, object_id, role, subject_id";

const COUNT: &str = "SELECT COUNT(*) FROM relationships";

const UPSERT: &str = "
    INSERT INTO relationships
        (object_kind, object_id, project, role, subject_kind, subject_id, expires_at, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
    ON CONFLICT(object_kind, object_id, role, subject_kind, subject_id)
    DO UPDATE SET expires_at = excluded.expires_at, record = excluded.record";

const DELETE: &str = "
    DELETE FROM relationships
    WHERE object_kind = ?1 AND object_id = ?2 AND role = ?3 AND subject_kind = ?4 AND subject_id = ?5";

const DELETE_SUBJECT: &str =
    "DELETE FROM relationships WHERE subject_kind = ?1 AND subject_id = ?2";

const DELETE_PROJECT: &str = "DELETE FROM relationships WHERE project = ?1";

const PRUNE_EXPIRED: &str = "
    DELETE FROM relationships WHERE rowid IN (
        SELECT rowid FROM relationships WHERE expires_at <= ?1 LIMIT ?2)";

// Relationships on records that are gone; a record created later under the
// same name is a new object with a new ID.
const PRUNE_ORPHANS: &str = "
    DELETE FROM relationships WHERE rowid IN (
        SELECT r.rowid FROM relationships r WHERE
            (r.object_kind = 'instance' AND NOT EXISTS (SELECT 1 FROM instances o
                WHERE o.id = r.object_id AND o.state <> 'removed'))
            OR (r.object_kind = 'workload' AND NOT EXISTS (SELECT 1 FROM workloads o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'job_group' AND NOT EXISTS (SELECT 1 FROM job_groups o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'pool' AND NOT EXISTS (SELECT 1 FROM sandbox_pools o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'volume' AND NOT EXISTS (SELECT 1 FROM volumes o
                WHERE o.id = r.object_id AND o.state <> 'removed'))
            OR (r.object_kind = 'backup' AND NOT EXISTS (SELECT 1 FROM volume_backups o
                WHERE o.id = r.object_id))
            OR (r.object_kind = 'checkpoint' AND NOT EXISTS (SELECT 1 FROM checkpoints o
                WHERE o.id = r.object_id AND o.state <> 'deleted'))
            OR (r.object_kind = 'template' AND NOT EXISTS (SELECT 1 FROM templates o
                WHERE o.id = r.object_id AND o.state <> 'deleted'))
            OR (r.object_kind = 'network' AND NOT EXISTS (SELECT 1 FROM private_networks o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'ledger' AND NOT EXISTS (SELECT 1 FROM ledgers o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'workspace' AND NOT EXISTS (SELECT 1 FROM workspaces o
                WHERE o.id = r.object_id AND o.state <> 'removed'))
            OR (r.object_kind = 'secret' AND NOT EXISTS (SELECT 1 FROM managed_secrets o
                WHERE o.name = r.object_id AND o.project = r.project))
            OR (r.subject_kind = 'token' AND NOT EXISTS (SELECT 1 FROM api_tokens t
                WHERE t.id = r.subject_id))
        LIMIT ?1)";

const ROLES: &str = "SELECT record FROM roles ORDER BY name";

const ROLE: &str = "SELECT record FROM roles WHERE name = ?1";

const ROLE_COUNT: &str = "SELECT COUNT(*) FROM roles";

const PUT_ROLE: &str = "
    INSERT INTO roles (name, record) VALUES (?1, ?2)
    ON CONFLICT(name) DO UPDATE SET record = excluded.record";

const DELETE_ROLE: &str = "DELETE FROM roles WHERE name = ?1";

const ROLE_IN_USE: &str = "SELECT EXISTS(SELECT 1 FROM relationships WHERE role = ?1)";

const TOKEN_BY_ID: &str =
    "SELECT id, name FROM api_tokens WHERE id = ?1 AND (?2 IS NULL OR project IS ?2)";

const TOKEN_BY_NAME: &str =
    "SELECT id, name FROM api_tokens WHERE name = ?1 AND (?2 IS NULL OR project IS ?2)";

const CLAIM: &str = "
    SELECT p.id, p.project, p.name FROM pool_claims c JOIN sandbox_pools p ON p.id = c.pool
    WHERE (c.id = ?1 OR c.request = ?1) AND (?2 IS NULL OR p.project = ?2)";

// The query that finds a record of `kind` by ID or name, with its ID, project,
// and name. An ID finds a record in any state, so that a client can follow a
// removal to its end and retry a request that removed it; a name finds only a
// record that still holds it.
fn record_query(kind: ObjectKind) -> Option<(Resource, &'static str)> {
    Some(match kind {
        ObjectKind::Instance => (
            Resource::Instance,
            "SELECT id, project, name FROM instances
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed')) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Workload => (
            Resource::Workload,
            "SELECT id, project, name FROM workloads
            WHERE (id = ?1 OR name = ?1) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::JobGroup => (
            Resource::JobGroup,
            "SELECT id, project, name FROM job_groups
            WHERE (id = ?1 OR name = ?1) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Pool => (
            Resource::Pool,
            "SELECT id, project, name FROM sandbox_pools
            WHERE (id = ?1 OR name = ?1) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Durable => (
            Resource::Durable,
            "SELECT id, project, name FROM durable_classes
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed')) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Script => (
            Resource::Script,
            "SELECT id, project, name FROM scripts
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed')) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Volume => (
            Resource::Volume,
            "SELECT id, project, name FROM volumes
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed')) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Backup => (
            Resource::Backup,
            "SELECT id, project, name FROM volume_backups
            WHERE (id = ?1 OR name = ?1) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Checkpoint => (
            Resource::Checkpoint,
            "SELECT id, project, name FROM checkpoints
            WHERE (id = ?1 OR (name = ?1 AND state <> 'deleted')) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Template => (
            Resource::Template,
            "SELECT id, project, name FROM templates
            WHERE (id = ?1 OR (name = ?1 AND state <> 'deleted')) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Network => (
            Resource::PrivateNetwork,
            "SELECT id, project, name FROM private_networks
            WHERE (id = ?1 OR name = ?1) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Ledger => (
            Resource::Ledger,
            "SELECT id, project, name FROM ledgers
            WHERE (id = ?1 OR name = ?1) AND (?2 IS NULL OR project = ?2)",
        ),
        ObjectKind::Workspace => (
            Resource::Workspace,
            "SELECT id, project, name FROM workspaces
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed')) AND (?2 IS NULL OR project = ?2)",
        ),
        // A secret is named, not numbered, within its project.
        ObjectKind::Secret => (
            Resource::Secret,
            "SELECT name, project, name FROM managed_secrets
            WHERE name = ?1 AND (?2 IS NULL OR project = ?2)",
        ),
        _ => return None,
    })
}

// What a subject may do with one action: everything in the scope it asked
// about, some records of the action's kind, or nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reach {
    Everything,

    Objects(BTreeSet<String>),

    Nothing,
}

// An object found from what a caller named, with the project it is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub object: Object,

    pub project: Option<ProjectId>,

    pub name: String,
}

fn roles(connection: &Connection) -> Result<BTreeMap<String, Role>> {
    let custom: Vec<Role> = records::list(connection, ROLES, [])?;
    Ok(Role::built_in()
        .into_iter()
        .chain(custom)
        .map(|role| (role.name.clone(), role))
        .collect())
}

fn find_role(connection: &Connection, name: &str) -> Result<Role> {
    if let Some(role) = Role::get_built_in(name) {
        return Ok(role);
    }

    records::get(connection, ROLE, [name])?
        .ok_or_else(|| StoreError::not_found(Resource::Role, name))
}

fn held(connection: &Connection, subject: &Subject, now: UnixMillis) -> Result<Vec<Relationship>> {
    records::list(
        connection,
        HELD,
        params![subject.kind().as_str(), subject.id(), now],
    )
}

// Whether a relationship reaches `object` in `project`: it is on the object,
// on the object's project, or on the cluster.
fn reaches(relationship: &Relationship, object: &Object, project: Option<ProjectId>) -> bool {
    match relationship.object.kind {
        ObjectKind::Cluster => true,
        ObjectKind::Project => {
            project.is_some_and(|project| relationship.object == Object::project(project))
        }
        _ => relationship.object == *object,
    }
}

// The patterns of every role the subject holds on `object`.
fn patterns(
    connection: &Connection,
    subject: &Subject,
    object: &Object,
    project: Option<ProjectId>,
    now: UnixMillis,
) -> Result<Vec<ActionPattern>> {
    let roles = roles(connection)?;
    Ok(held(connection, subject, now)?
        .iter()
        .filter(|relationship| reaches(relationship, object, project))
        .filter_map(|relationship| roles.get(&relationship.role))
        .flat_map(|role| role.actions.iter().copied())
        .collect())
}

fn holds(
    connection: &Connection,
    subject: &Subject,
    action: Action,
    object: &Object,
    project: Option<ProjectId>,
    now: UnixMillis,
) -> Result<bool> {
    Ok(patterns(connection, subject, object, project, now)?
        .into_iter()
        .any(|pattern| pattern.matches(action)))
}

pub(crate) fn prune(connection: &Connection, now: UnixMillis) -> Result<()> {
    connection
        .prepare_cached(PRUNE_EXPIRED)?
        .execute(params![now, PRUNE_BATCH])?;
    connection
        .prepare_cached(PRUNE_ORPHANS)?
        .execute([PRUNE_BATCH])?;
    Ok(())
}

pub(crate) fn insert(
    connection: &Connection,
    relationship: &Relationship,
    now: UnixMillis,
) -> Result<()> {
    prune(connection, now)?;
    find_role(connection, &relationship.role)?;
    records::ensure_capacity(
        connection,
        COUNT,
        [],
        MAX_RELATIONSHIPS,
        StoreError::quota_exceeded(format!(
            "the cluster holds its maximum of {MAX_RELATIONSHIPS} relationships"
        )),
    )?;
    connection.prepare_cached(UPSERT)?.execute(params![
        relationship.object.kind.as_str(),
        relationship.object.id,
        relationship.project,
        relationship.role,
        relationship.subject.kind().as_str(),
        relationship.subject.id(),
        relationship.expires_at,
        records::encode(relationship)?
    ])?;
    Ok(())
}

pub(crate) fn remove_subject(connection: &Connection, subject: &Subject) -> Result<()> {
    connection
        .prepare_cached(DELETE_SUBJECT)?
        .execute(params![subject.kind().as_str(), subject.id()])?;
    Ok(())
}

pub(crate) fn remove_project(connection: &Connection, project: ProjectId) -> Result<()> {
    connection
        .prepare_cached(DELETE_PROJECT)?
        .execute([project])?;
    Ok(())
}

impl ControllerStore {
    // What `subject` may do with `action` in `project`, or, without one,
    // across the cluster. Root, which has no subject, may do everything.
    pub fn reach(
        &self,
        subject: Option<&Subject>,
        action: Action,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<Reach> {
        let Some(subject) = subject else {
            return Ok(Reach::Everything);
        };

        let roles = roles(&self.connection)?;
        let allows = |relationship: &Relationship| {
            roles
                .get(&relationship.role)
                .is_some_and(|role| role.allows(action))
        };
        let mut objects = BTreeSet::new();
        for relationship in held(&self.connection, subject, now)? {
            if !allows(&relationship) {
                continue;
            }

            match relationship.object.kind {
                ObjectKind::Cluster => return Ok(Reach::Everything),
                ObjectKind::Project
                    if project
                        .is_some_and(|project| relationship.object == Object::project(project)) =>
                {
                    return Ok(Reach::Everything);
                }
                kind if kind == action.kind
                    && project.is_some()
                    && relationship.project == project =>
                {
                    objects.insert(relationship.object.id);
                }
                _ => {}
            }
        }
        Ok(if objects.is_empty() {
            Reach::Nothing
        } else {
            Reach::Objects(objects)
        })
    }

    pub fn holds(
        &self,
        subject: Option<&Subject>,
        action: Action,
        object: &Object,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<bool> {
        match subject {
            None => Ok(true),
            Some(subject) => holds(&self.connection, subject, action, object, project, now),
        }
    }

    // The projects a subject holds any role in, or `None` when it holds one
    // on the cluster and so reaches every project.
    pub fn reached_projects(
        &self,
        subject: Option<&Subject>,
        now: UnixMillis,
    ) -> Result<Option<BTreeSet<ProjectId>>> {
        let Some(subject) = subject else {
            return Ok(None);
        };

        let mut projects = BTreeSet::new();
        for relationship in held(&self.connection, subject, now)? {
            match relationship.project {
                None => return Ok(None),
                Some(project) => {
                    projects.insert(project);
                }
            }
        }
        Ok(Some(projects))
    }

    // The object a caller names, looked up within the request's project;
    // a project is looked up by name or ID among every project.
    pub fn resolve_object(&self, target: &ObjectTarget) -> Result<Resolved> {
        match (target.kind, &target.name) {
            (ObjectKind::Cluster, _) => Ok(Resolved {
                object: Object::cluster(),
                project: None,
                name: "cluster".to_owned(),
            }),
            (ObjectKind::Project, None) => {
                let project = projects::find(&self.connection, self.project())?;
                Ok(Resolved {
                    object: Object::project(project.id),
                    project: Some(project.id),
                    name: project.name,
                })
            }
            (ObjectKind::Project, Some(name)) => {
                let project = self.find_project(name)?;
                Ok(Resolved {
                    object: Object::project(project.id),
                    project: Some(project.id),
                    name: project.name,
                })
            }
            (kind, Some(name)) => {
                let (resource, query) = record_query(kind).ok_or_else(|| {
                    StoreError::invalid(format!("roles are not granted on one {kind}"))
                })?;
                self.resolve_record(kind, resource, query, name)
            }
            (kind, None) => Err(StoreError::invalid(format!("name the {kind}"))),
        }
    }

    // The pool a claim belongs to: a claim is reached through its pool.
    pub fn resolve_claim(&self, target: &str) -> Result<Resolved> {
        self.resolve_record(ObjectKind::Pool, Resource::Pool, CLAIM, target)
    }

    fn resolve_record(
        &self,
        kind: ObjectKind,
        resource: Resource,
        query: &str,
        target: &str,
    ) -> Result<Resolved> {
        let mut statement = self.connection.prepare_cached(query)?;
        let found: Vec<(String, ProjectId, Option<String>)> = statement
            .query_map(params![target, self.scope], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        match found.as_slice() {
            [] => Err(StoreError::not_found(resource, target)),
            [(id, project, name)] => Ok(Resolved {
                object: Object {
                    kind,
                    id: id.clone(),
                },
                project: Some(*project),
                name: name.clone().unwrap_or_else(|| id.clone()),
            }),
            _ => Err(StoreError::conflict(format!(
                "{target} names several records; use an ID or select a project"
            ))),
        }
    }

    pub fn resolve_subject(&self, target: &SubjectTarget) -> Result<(Subject, String)> {
        let query = match target.name.parse::<TokenId>() {
            Ok(_) => TOKEN_BY_ID,
            Err(_) => TOKEN_BY_NAME,
        };
        let scope = self.scope;
        let mut statement = self.connection.prepare_cached(query)?;
        let found: Vec<(TokenId, String)> = statement
            .query_map(params![target.name, scope], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        match found.as_slice() {
            [] => Err(StoreError::not_found(Resource::Token, target.name.clone())),
            [(id, name)] => Ok((Subject::Token { id: *id }, name.clone())),
            _ => Err(StoreError::conflict(format!(
                "several tokens are named {}; use the token's ID",
                target.name
            ))),
        }
    }

    // Whether `granter` may grant `role` on the object: it needs
    // `access.write` there, and either holds every action of the role there
    // or holds `access.write` on the cluster.
    pub fn may_grant(
        &self,
        granter: Option<&Subject>,
        role: &str,
        resolved: &Resolved,
        now: UnixMillis,
    ) -> Result<bool> {
        let Some(granter) = granter else {
            return Ok(true);
        };

        let role = find_role(&self.connection, role)?;
        let write = Action::new(ObjectKind::Access, Verb::Write);
        let held = patterns(
            &self.connection,
            granter,
            &resolved.object,
            resolved.project,
            now,
        )?;
        if !held.iter().any(|pattern| pattern.matches(write)) {
            return Ok(false);
        }

        if holds(
            &self.connection,
            granter,
            write,
            &Object::cluster(),
            None,
            now,
        )? {
            return Ok(true);
        }

        Ok(role
            .actions
            .iter()
            .all(|wanted| held.iter().any(|pattern| pattern.covers(*wanted))))
    }

    // Writes a relationship the caller was allowed to grant.
    pub fn grant(
        &mut self,
        request: RequestId,
        relationship: &Relationship,
    ) -> Result<Relationship> {
        let tx = self.connection.write()?;
        if let Some(granted) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Access,
            request,
            |granted: Relationship| {
                (granted.object == relationship.object
                    && granted.role == relationship.role
                    && granted.subject == relationship.subject)
                    .then_some(granted)
            },
        )? {
            return Ok(granted);
        }

        insert(&tx, relationship, relationship.created_at)?;
        receipts::insert(&tx, self.scope, RequestKind::Access, request, relationship)?;
        tx.commit()?;
        Ok(relationship.clone())
    }

    pub fn revoke(
        &mut self,
        object: &Object,
        role: &str,
        subject: &Subject,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        prune(&tx, now)?;
        let removed = tx.prepare_cached(DELETE)?.execute(params![
            object.kind.as_str(),
            object.id,
            role,
            subject.kind().as_str(),
            subject.id()
        ])?;
        if removed == 0 {
            return Err(StoreError::not_found(
                Resource::Relationship,
                format!("{object}#{role}@{subject}"),
            ));
        }

        tx.commit()?;
        Ok(())
    }

    pub fn relationships_on(&self, object: &Object, now: UnixMillis) -> Result<Vec<Relationship>> {
        records::list(
            &self.connection,
            ON_OBJECT,
            params![object.kind.as_str(), object.id, now],
        )
    }

    pub fn relationships_of(
        &self,
        subject: &Subject,
        now: UnixMillis,
    ) -> Result<Vec<Relationship>> {
        held(&self.connection, subject, now)
    }

    // Relationships in one project, or with `None` in every project and on
    // the cluster.
    pub fn relationships(
        &self,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<Vec<Relationship>> {
        records::list(&self.connection, IN_PROJECT, params![project, now])
    }

    pub fn roles(&self) -> Result<Vec<Role>> {
        Ok(roles(&self.connection)?.into_values().collect())
    }

    pub fn find_role(&self, name: &str) -> Result<Role> {
        find_role(&self.connection, name)
    }

    pub fn put_role(&mut self, role: &Role) -> Result<Role> {
        let tx = self.connection.write()?;
        if Role::get_built_in(&role.name).is_some() {
            return Err(StoreError::conflict(format!(
                "{} is a built-in role and cannot change",
                role.name
            )));
        }

        let exists = records::get::<Role>(&tx, ROLE, [&role.name])?.is_some();
        if !exists {
            records::ensure_capacity(
                &tx,
                ROLE_COUNT,
                [],
                MAX_ROLES,
                StoreError::quota_exceeded(format!(
                    "the cluster holds its maximum of {MAX_ROLES} custom roles"
                )),
            )?;
        }

        tx.prepare_cached(PUT_ROLE)?
            .execute(params![role.name, records::encode(role)?])?;
        tx.commit()?;
        Ok(role.clone())
    }

    pub fn remove_role(&mut self, name: &str) -> Result<Role> {
        let tx = self.connection.write()?;
        if Role::get_built_in(name).is_some() {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in role and cannot be removed"
            )));
        }

        let role: Role = records::get(&tx, ROLE, [name])?
            .ok_or_else(|| StoreError::not_found(Resource::Role, name))?;
        if records::exists(&tx, ROLE_IN_USE, [name])? {
            return Err(StoreError::conflict(format!(
                "role {name} is still granted; revoke it first"
            )));
        }

        tx.prepare_cached(DELETE_ROLE)?.execute([name])?;
        tx.commit()?;
        Ok(role)
    }
}

#[cfg(test)]
mod tests;
