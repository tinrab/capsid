use std::{
    collections::{BTreeMap, BTreeSet},
    iter,
};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    AuthorityId, Instance, OidcId, ProjectId, RequestId, ScriptId, TokenId, WorkloadId,
    access::{
        Action, ActionPattern, MAX_ROLES, Object, ObjectKind, ObjectTarget, Relationship, Role,
        Subject, SubjectKind, SubjectTarget, Verb,
    },
    ca::Kind,
    kind::kind_of_access_id,
    time::UnixMillis,
    workload::{Lifecycle, Workload},
};
use rusqlite::{Connection, params, types::FromSql};

use crate::{
    controller::{
        ControllerStore, authorities, oidc,
        projects::{self, owner_column},
        workloads,
    },
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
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

const IN_PROJECT: &str = concat!(
    "
    SELECT record FROM relationships
    WHERE (",
    in_scope!("?1"),
    ")
        AND (expires_at IS NULL OR expires_at > ?2)
    ORDER BY object_kind, object_id, role, subject_id"
);

const COUNT: &str = "SELECT COUNT(*) FROM relationships";

const PUT_RELATIONSHIP: &str = "
    INSERT INTO relationships
        (object_kind, object_id, project, role, subject_kind, subject_id, expires_at, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
    ON CONFLICT(object_kind, object_id, role, subject_kind, subject_id)
    DO UPDATE SET expires_at = excluded.expires_at, record = excluded.record";

const DELETE_RELATIONSHIP: &str = "
    DELETE FROM relationships
    WHERE object_kind = ?1 AND object_id = ?2 AND role = ?3 AND subject_kind = ?4 AND subject_id = ?5";

const DELETE_SUBJECT: &str =
    "DELETE FROM relationships WHERE subject_kind = ?1 AND subject_id = ?2";

// The grants to every principal of one SSH authority, whose subject IDs are
// `AUTHORITY/PRINCIPAL`; an authority's ID is a UUID, with no `%` or `_`.
const DELETE_SSH_AUTHORITY: &str =
    "DELETE FROM relationships WHERE subject_kind = 'ssh' AND subject_id LIKE ?1 || '/%'";

// The grants to the people and groups of one provider, whose subject IDs
// are `PROVIDER/NAME`.
const DELETE_OIDC_PROVIDER: &str = "
    DELETE FROM relationships
    WHERE subject_kind IN ('person', 'group') AND subject_id LIKE ?1 || '/%'";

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
            OR (r.object_kind = 'function' AND NOT EXISTS (SELECT 1 FROM functions o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'volume' AND NOT EXISTS (SELECT 1 FROM volumes o
                WHERE o.id = r.object_id AND o.state <> 'removed'))
            OR (r.object_kind = 'backup' AND NOT EXISTS (SELECT 1 FROM volume_backups o
                WHERE o.id = r.object_id))
            OR (r.object_kind = 'checkpoint' AND NOT EXISTS (SELECT 1 FROM checkpoints o
                WHERE o.id = r.object_id AND o.state <> 'deleted'))
            OR (r.object_kind = 'network' AND NOT EXISTS (SELECT 1 FROM private_networks o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'ledger' AND NOT EXISTS (SELECT 1 FROM ledgers o
                WHERE o.id = r.object_id AND o.name IS NOT NULL))
            OR (r.object_kind = 'dataset' AND NOT EXISTS (SELECT 1 FROM datasets o
                WHERE o.id = r.object_id))
            OR (r.object_kind = 'workspace' AND NOT EXISTS (SELECT 1 FROM workspaces o
                WHERE o.id = r.object_id AND o.state <> 'removed'))
            OR (r.object_kind = 'kind' AND NOT EXISTS (SELECT 1 FROM kinds o
                WHERE o.id = r.object_id))
            OR (r.object_kind = 'object' AND NOT EXISTS (SELECT 1 FROM custom_objects o
                WHERE o.kind || '/' || o.id = r.object_id))
            OR (r.object_kind = 'secret' AND NOT EXISTS (SELECT 1 FROM managed_secrets o
                WHERE o.name = r.object_id AND o.project = r.project))
            OR (r.subject_kind = 'token' AND NOT EXISTS (SELECT 1 FROM api_tokens t
                WHERE t.id = r.subject_id))
            OR (r.subject_kind = 'workload' AND NOT EXISTS (SELECT 1 FROM workloads w
                WHERE w.id = r.subject_id AND w.state = 'active'))
            OR (r.subject_kind = 'ssh' AND NOT EXISTS (SELECT 1 FROM authorities a
                WHERE r.subject_id LIKE a.id || '/%'))
            OR (r.subject_kind IN ('person', 'group') AND NOT EXISTS (
                SELECT 1 FROM oidc_providers o WHERE r.subject_id LIKE o.id || '/%'))
        LIMIT ?1)";

const ROLES: &str = "SELECT record FROM roles ORDER BY owner, name";

const ROLE: &str = "SELECT record FROM roles WHERE owner = ?1 AND name = ?2";

const ROLE_COUNT: &str = "SELECT COUNT(*) FROM roles WHERE owner = ?1";

const PUT_ROLE: &str = "
    INSERT INTO roles (owner, name, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(owner, name) DO UPDATE SET record = excluded.record";

const DELETE_ROLE: &str = "DELETE FROM roles WHERE owner = ?1 AND name = ?2";

const DELETE_OWNED_ROLES: &str = "DELETE FROM roles WHERE owner = ?1";

// Grants of a role owned by a project can only be in its subtree.
const ROLE_IN_USE: &str = concat!(
    "
    SELECT EXISTS(SELECT 1 FROM relationships WHERE role = ?1
        AND (",
    in_scope!("?2"),
    "))"
);

const TOKEN_BY_ID: &str = concat!(
    "
    SELECT id, name FROM api_tokens
    WHERE id = ?1
        AND (",
    in_scope!("?2"),
    ")"
);

const TOKEN_BY_NAME: &str = concat!(
    "
    SELECT id, name FROM api_tokens
    WHERE name = ?1
        AND (",
    in_scope!("?2"),
    ")"
);

const SCRIPT_BY_ID: &str = concat!(
    "
    SELECT id, name FROM scripts
    WHERE id = ?1 AND state <> 'removed'
        AND (",
    in_scope!("?2"),
    ")"
);

const SCRIPT_BY_NAME: &str = concat!(
    "
    SELECT id, name FROM scripts
    WHERE name = ?1 AND state <> 'removed'
        AND (",
    in_scope!("?2"),
    ")"
);

const WORKLOAD_BY_ID: &str = concat!(
    "
    SELECT id, COALESCE(name, id) FROM workloads
    WHERE id = ?1 AND state = 'active'
        AND (",
    in_scope!("?2"),
    ")"
);

const WORKLOAD_BY_NAME: &str = concat!(
    "
    SELECT id, COALESCE(name, id) FROM workloads
    WHERE name = ?1 AND state = 'active'
        AND (",
    in_scope!("?2"),
    ")"
);

// Whether Capsid keeps the workload for itself: a project's script host, or a
// sandbox that a guest or a script started.
const KEPT: &str = "
    SELECT json_extract(record, '$.script_host') IS NOT NULL
        OR id IN (SELECT workload FROM guest_children)
    FROM workloads WHERE id = ?1";

const CLAIM: &str = concat!(
    "
    SELECT p.id, p.project, p.name FROM pool_claims c JOIN sandbox_pools p ON p.id = c.pool
    WHERE (c.id = ?1 OR c.request = ?1)
        AND (",
    in_scope!("p.project", "?2"),
    ")"
);

const CALL: &str = concat!(
    "
    SELECT f.id, f.project, f.name FROM function_calls c JOIN functions f ON f.id = c.function
    WHERE c.id = ?1
        AND (",
    in_scope!("f.project", "?2"),
    ")"
);

// The query that finds a record of `kind` by ID or name, with its ID, project,
// and name. An ID finds a record in any state, so that a client can follow a
// removal to its end and retry a request that removed it; a name finds only a
// record that still holds it.
fn record_query(kind: ObjectKind) -> Option<(Resource, &'static str)> {
    Some(match kind {
        ObjectKind::Instance => (
            Resource::Instance,
            concat!(
                "SELECT id, project, name FROM instances
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed'))
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Workload => (
            Resource::Workload,
            concat!(
                "SELECT id, project, name FROM workloads
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::JobGroup => (
            Resource::JobGroup,
            concat!(
                "SELECT id, project, name FROM job_groups
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Pool => (
            Resource::Pool,
            concat!(
                "SELECT id, project, name FROM sandbox_pools
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Function => (
            Resource::Function,
            concat!(
                "SELECT id, project, name FROM functions
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Durable => (
            Resource::Durable,
            concat!(
                "SELECT id, project, name FROM durable_classes
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed'))
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Script => (
            Resource::Script,
            concat!(
                "SELECT id, project, name FROM scripts
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed'))
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Volume => (
            Resource::Volume,
            concat!(
                "SELECT id, project, name FROM volumes
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed'))
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Backup => (
            Resource::Backup,
            concat!(
                "SELECT id, project, name FROM volume_backups
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Checkpoint => (
            Resource::Checkpoint,
            concat!(
                "SELECT id, project, name FROM checkpoints
            WHERE (id = ?1 OR (name = ?1 AND state <> 'deleted'))
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Network => (
            Resource::PrivateNetwork,
            concat!(
                "SELECT id, project, name FROM private_networks
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Ledger => (
            Resource::Ledger,
            concat!(
                "SELECT id, project, name FROM ledgers
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Fault => (
            Resource::Fault,
            concat!(
                "SELECT id, project, id FROM faults
            WHERE id = ?1
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Bucket => (
            Resource::Bucket,
            concat!(
                "SELECT id, project, name FROM buckets
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Kms => (
            Resource::KmsKey,
            concat!(
                "SELECT id, project, name FROM kms_keys
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Ca => (
            Resource::Authority,
            concat!(
                "SELECT id, project, name FROM authorities
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Dataset => (
            Resource::Dataset,
            concat!(
                "SELECT id, project, name FROM datasets
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Workspace => (
            Resource::Workspace,
            concat!(
                "SELECT id, project, name FROM workspaces
            WHERE (id = ?1 OR (name = ?1 AND state <> 'removed'))
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        ObjectKind::Oidc => (
            Resource::OidcProvider,
            concat!(
                "SELECT id, project, name FROM oidc_providers
            WHERE (id = ?1 OR name = ?1)
                AND (",
                in_scope!("?2"),
                ")"
            ),
        ),
        // A secret is named, not numbered, within its project.
        ObjectKind::Secret => (
            Resource::Secret,
            concat!(
                "SELECT name, project, name FROM managed_secrets
            WHERE name = ?1
                AND (",
                in_scope!("?2"),
                ")"
            ),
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

// Every role, built-in and custom, by owner and name.
struct Roles(BTreeMap<(Option<ProjectId>, String), Role>);

impl Roles {
    fn load(connection: &Connection) -> Result<Self> {
        let custom: Vec<Role> = records::list(connection, ROLES, [])?;
        Ok(Self(
            Role::built_in()
                .into_iter()
                .chain(custom)
                .map(|role| ((role.owner, role.name.clone()), role))
                .collect(),
        ))
    }

    // The role a grant in the project at the end of `path` names: the
    // nearest project's on the path, then the cluster's or a built-in one.
    fn named(&self, name: &str, path: &[ProjectId]) -> Option<&Role> {
        path.iter()
            .rev()
            .map(|project| Some(*project))
            .chain([None])
            .find_map(|owner| self.0.get(&(owner, name.to_owned())))
    }
}

// The projects from the top down to `project`; none for the cluster.
fn path(connection: &Connection, project: Option<ProjectId>) -> Result<Vec<ProjectId>> {
    Ok(match project {
        Some(project) => projects::path_ids(connection, project)?,
        None => Vec::new(),
    })
}

// The part of `path` down to the project a relationship was granted in,
// whose roles it may name.
fn granted_in<'p>(relationship: &Relationship, path: &'p [ProjectId]) -> &'p [ProjectId] {
    match relationship.project {
        Some(project) => path
            .iter()
            .position(|on| *on == project)
            .map_or(&[], |index| &path[..=index]),
        None => &[],
    }
}

fn find_role(connection: &Connection, project: Option<ProjectId>, name: &str) -> Result<Role> {
    Roles::load(connection)?
        .named(name, &path(connection, project)?)
        .cloned()
        .ok_or_else(|| StoreError::missing(Resource::Role, name))
}

// Who a check is for: a subject, and the groups it acts with; a role any
// of them holds counts.
#[derive(Debug, Clone, Copy)]
pub struct Holder<'a> {
    pub subject: &'a Subject,

    pub groups: &'a [Subject],
}

impl<'a> Holder<'a> {
    pub fn of(subject: &'a Subject) -> Self {
        Self {
            subject,
            groups: &[],
        }
    }
}

fn held(connection: &Connection, holder: Holder<'_>, now: UnixMillis) -> Result<Vec<Relationship>> {
    let mut relationships = Vec::new();
    for subject in iter::once(holder.subject).chain(holder.groups) {
        relationships.extend(subject_held(connection, subject, now)?);
    }
    Ok(relationships)
}

fn subject_held(
    connection: &Connection,
    subject: &Subject,
    now: UnixMillis,
) -> Result<Vec<Relationship>> {
    records::list(
        connection,
        HELD,
        params![subject.kind().as_str(), subject.id(), now],
    )
}

// Whether a relationship reaches `object`, in the project at the end of
// `path`: it is on the object, on the object's project or a project above it,
// or on the cluster.
fn reaches(relationship: &Relationship, object: &Object, path: &[ProjectId]) -> bool {
    match relationship.object.kind {
        ObjectKind::Cluster => true,
        ObjectKind::Project => path
            .iter()
            .any(|project| relationship.object == Object::project(*project)),
        // A grant on a kind is made in a project, and reaches the kind and
        // its objects there and below.
        ObjectKind::Kind => {
            let within = relationship
                .project
                .is_none_or(|project| path.contains(&project));
            let of_kind = object.kind == ObjectKind::Object
                && kind_of_access_id(&object.id) == Some(relationship.object.id.as_str());
            within && (relationship.object == *object || of_kind)
        }
        _ => relationship.object == *object,
    }
}

// The patterns of every role the subject holds on `object`.
fn patterns(
    connection: &Connection,
    holder: Holder<'_>,
    object: &Object,
    project: Option<ProjectId>,
    now: UnixMillis,
) -> Result<Vec<ActionPattern>> {
    let roles = Roles::load(connection)?;
    let path = path(connection, project)?;
    Ok(held(connection, holder, now)?
        .iter()
        .filter(|relationship| reaches(relationship, object, &path))
        .filter_map(|relationship| roles.named(&relationship.role, granted_in(relationship, &path)))
        .flat_map(|role| role.actions.iter().copied())
        .collect())
}

fn holds(
    connection: &Connection,
    holder: Holder<'_>,
    action: Action,
    object: &Object,
    project: Option<ProjectId>,
    now: UnixMillis,
) -> Result<bool> {
    Ok(patterns(connection, holder, object, project, now)?
        .into_iter()
        .any(|pattern| pattern.matches(action)))
}

pub(crate) fn prune(connection: &Connection, now: UnixMillis) -> Result<()> {
    records::execute(connection, PRUNE_EXPIRED, params![now, PRUNE_BATCH])?;
    records::execute(connection, PRUNE_ORPHANS, [PRUNE_BATCH])?;
    Ok(())
}

pub(crate) fn insert(
    connection: &Connection,
    relationship: &Relationship,
    now: UnixMillis,
) -> Result<()> {
    prune(connection, now)?;
    find_role(connection, relationship.project, &relationship.role)?;
    records::ensure_capacity(connection, COUNT, [], MAX_RELATIONSHIPS, || {
        StoreError::quota_exceeded(format!(
            "the cluster holds its maximum of {MAX_RELATIONSHIPS} relationships"
        ))
    })?;
    records::execute(
        connection,
        PUT_RELATIONSHIP,
        params![
            relationship.object.kind.as_str(),
            relationship.object.id,
            relationship.project,
            relationship.role,
            relationship.subject.kind().as_str(),
            relationship.subject.id(),
            relationship.expires_at,
            records::encode(relationship)?
        ],
    )?;
    Ok(())
}

pub(crate) fn remove_subject(connection: &Connection, subject: &Subject) -> Result<()> {
    records::execute(
        connection,
        DELETE_SUBJECT,
        params![subject.kind().as_str(), subject.id()],
    )?;
    Ok(())
}

pub(crate) fn remove_ssh_authority(connection: &Connection, authority: AuthorityId) -> Result<()> {
    records::execute(connection, DELETE_SSH_AUTHORITY, [authority])?;
    Ok(())
}

pub(crate) fn remove_oidc_provider(connection: &Connection, provider: OidcId) -> Result<()> {
    records::execute(connection, DELETE_OIDC_PROVIDER, [provider])?;
    Ok(())
}

pub(crate) fn remove_project(connection: &Connection, project: ProjectId) -> Result<()> {
    records::execute(connection, DELETE_PROJECT, [project])?;
    records::execute(
        connection,
        DELETE_OWNED_ROLES,
        [owner_column(Some(project))],
    )?;
    Ok(())
}

impl ControllerStore {
    // What `subject` may do with `action` in `project`, or, without one,
    // across the cluster. Root, which has no subject, may do everything.
    pub fn reach(
        &self,
        holder: Option<Holder<'_>>,
        action: Action,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<Reach> {
        let tx = self.connection.snapshot()?;
        let Some(holder) = holder else {
            return Ok(Reach::Everything);
        };

        let roles = Roles::load(&tx)?;
        let path = path(&tx, project)?;
        let allows = |relationship: &Relationship| {
            roles
                .named(&relationship.role, granted_in(relationship, &path))
                .is_some_and(|role| role.allows(action))
        };
        let mut objects = BTreeSet::new();
        for relationship in held(&tx, holder, now)? {
            if !allows(&relationship) {
                continue;
            }

            match relationship.object.kind {
                ObjectKind::Cluster => return Ok(Reach::Everything),
                ObjectKind::Project
                    if path
                        .iter()
                        .any(|on| relationship.object == Object::project(*on)) =>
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
        holder: Option<Holder<'_>>,
        action: Action,
        object: &Object,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<bool> {
        match holder {
            None => Ok(true),
            Some(holder) => holds(&self.connection, holder, action, object, project, now),
        }
    }

    // Whether the subject holds any role in the project, or above it.
    pub fn reaches_project(
        &self,
        holder: Option<Holder<'_>>,
        project: ProjectId,
        now: UnixMillis,
    ) -> Result<bool> {
        let Some(reached) = self.reached_projects(holder, now)? else {
            return Ok(true);
        };

        let path = projects::path_ids(&self.connection, project)?;
        Ok(path.iter().any(|on| reached.contains(on)))
    }

    // The projects a subject holds any role in, or `None` when it holds one
    // on the cluster and so reaches every project. A role in a project
    // reaches every project below it too.
    pub fn reached_projects(
        &self,
        holder: Option<Holder<'_>>,
        now: UnixMillis,
    ) -> Result<Option<BTreeSet<ProjectId>>> {
        let Some(holder) = holder else {
            return Ok(None);
        };

        let mut projects = BTreeSet::new();
        for relationship in held(&self.connection, holder, now)? {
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
            (ObjectKind::Kind, Some(name)) => {
                let kind = self.find_kind(name)?;
                Ok(Resolved {
                    object: Object {
                        kind: ObjectKind::Kind,
                        id: kind.id.to_string(),
                    },
                    project: Some(self.project()),
                    name: kind.name,
                })
            }
            (ObjectKind::Object, Some(name)) => {
                let (kind, name) = name.split_once('/').ok_or_else(|| {
                    StoreError::invalid(format!("an object is named KIND/NAME: {name}"))
                })?;
                let object = self.find_custom_object(kind, name)?;
                Ok(Resolved {
                    object: Object {
                        kind: ObjectKind::Object,
                        id: object.access_id(),
                    },
                    project: Some(object.project),
                    name: format!("{}/{}", object.kind_name, object.name),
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

    // An object of a kind, or its kind when no object has the name yet, since
    // a write then creates it.
    pub fn resolve_custom_object(&self, target: &str) -> Result<Resolved> {
        let object = ObjectTarget {
            kind: ObjectKind::Object,
            name: Some(target.to_owned()),
        };
        match self.resolve_object(&object) {
            Err(error) if error.is_not_found() => {
                let kind = target.split_once('/').map_or(target, |(kind, _)| kind);
                self.resolve_object(&ObjectTarget {
                    kind: ObjectKind::Kind,
                    name: Some(kind.to_owned()),
                })
            }
            resolved => resolved,
        }
    }

    // The pool a claim belongs to: a claim is reached through its pool.
    pub fn resolve_call(&self, target: &str) -> Result<Resolved> {
        self.resolve_record(ObjectKind::Function, Resource::Call, CALL, target)
    }

    // A function of the project itself, or the project when one above shares a
    // function with it: who may act on the functions here may call it.
    pub fn resolve_callable(&self, target: &str) -> Result<Resolved> {
        let function = self.find_callable_function(target)?;
        Ok(
            if projects::visible(&self.connection, self.scope, function.project)? {
                Resolved {
                    object: Object {
                        kind: ObjectKind::Function,
                        id: function.id.to_string(),
                    },
                    project: Some(function.project),
                    name: function.name.to_string(),
                }
            } else {
                let project = self.project();
                Resolved {
                    object: Object::project(project),
                    project: Some(project),
                    name: function.name.to_string(),
                }
            },
        )
    }

    // A checkpoint to fork. One that a project above shares, in a project the
    // caller cannot see, is checked on the project the request acts in, which
    // the fork starts in.
    pub fn resolve_forkable(&self, target: &str) -> Result<Resolved> {
        let record = self.find_forkable_checkpoint(target)?;
        let name = record.name.clone().unwrap_or_else(|| record.id.to_string());
        Ok(
            if projects::visible(&self.connection, self.scope, record.project)? {
                Resolved {
                    object: Object {
                        kind: ObjectKind::Checkpoint,
                        id: record.id.to_string(),
                    },
                    project: Some(record.project),
                    name,
                }
            } else {
                let project = self.project();
                Resolved {
                    object: Object::project(project),
                    project: Some(project),
                    name,
                }
            },
        )
    }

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
        let found: Vec<(String, ProjectId, Option<String>)> = records::rows(
            &self.connection,
            query,
            params![target, self.scope.glob()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        match found.as_slice() {
            [] => Err(StoreError::missing(resource, target)),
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

    // The workload whose roles a sandbox acts with when it calls the project
    // API or reconciles a kind: one of the project's own, not one Capsid
    // keeps.
    pub fn acting_workload(&self, instance: &Instance) -> Result<Workload> {
        let workload = workloads::owner(&self.connection, instance.id)?.ok_or_else(|| {
            StoreError::denied("a sandbox outside a workload holds no roles for the project API")
        })?;
        if workload.state != Lifecycle::Active
            || records::one_row(&self.connection, KEPT, [workload.id], |row| row.get(0))?
        {
            return Err(StoreError::denied(format!(
                "workload {} holds no roles for the project API",
                workload.name
            )));
        }
        Ok(workload)
    }

    pub fn resolve_subject(&self, target: &SubjectTarget) -> Result<(Subject, String)> {
        match target.kind {
            SubjectKind::Token => {
                let query = match target.name.parse::<TokenId>() {
                    Ok(_) => TOKEN_BY_ID,
                    Err(_) => TOKEN_BY_NAME,
                };
                let (id, name) =
                    self.resolve_named(query, Resource::Token, "token", &target.name)?;
                Ok((Subject::Token { id }, name))
            }
            SubjectKind::Script => {
                let query = match target.name.parse::<ScriptId>() {
                    Ok(_) => SCRIPT_BY_ID,
                    Err(_) => SCRIPT_BY_NAME,
                };
                let (id, name) =
                    self.resolve_named(query, Resource::Script, "script", &target.name)?;
                Ok((Subject::Script { id }, name))
            }
            // A guest child acts for its parent through its budget, so no
            // grant spreads down a tree of sandboxes that nobody granted.
            SubjectKind::Workload => {
                let query = match target.name.parse::<WorkloadId>() {
                    Ok(_) => WORKLOAD_BY_ID,
                    Err(_) => WORKLOAD_BY_NAME,
                };
                let (id, name): (WorkloadId, String) =
                    self.resolve_named(query, Resource::Workload, "workload", &target.name)?;
                if records::one_row(&self.connection, KEPT, [id], |row| row.get(0))? {
                    return Err(StoreError::denied(format!(
                        "workload {name} is one Capsid keeps, and holds no roles"
                    )));
                }
                Ok((Subject::Workload { id }, name))
            }
            SubjectKind::Ssh => {
                let invalid = || {
                    StoreError::invalid(format!(
                        "an SSH subject is ssh/AUTHORITY/PRINCIPAL: {}",
                        target.name
                    ))
                };
                let (authority, principal) = target.name.split_once('/').ok_or_else(invalid)?;
                let authority =
                    authorities::by_target(&self.connection, self.project(), authority)?;
                if authority.kind != Kind::Ssh {
                    return Err(StoreError::invalid(format!(
                        "{} is a TLS authority; only an SSH authority's principals hold roles",
                        authority.name
                    )));
                }

                authority.check_principals(&[principal.to_owned()])?;
                let name = format!("{}/{principal}", authority.name);
                Ok((
                    Subject::Ssh {
                        authority: authority.id,
                        principal: principal.to_owned(),
                    },
                    name,
                ))
            }
            SubjectKind::Person | SubjectKind::Group => {
                let (provider, name) = target.name.split_once('/').ok_or_else(|| {
                    StoreError::invalid(format!(
                        "a {} subject is {}/PROVIDER/NAME: {}",
                        target.kind, target.kind, target.name
                    ))
                })?;
                let provider = oidc::for_subject(&self.connection, self.scope.project(), provider)?;
                let shown = format!("{}/{name}", provider.name);
                let name = name.to_owned();
                let subject = if target.kind == SubjectKind::Person {
                    Subject::Person {
                        provider: provider.id,
                        name,
                    }
                } else {
                    Subject::Group {
                        provider: provider.id,
                        name,
                    }
                };
                Ok((subject, shown))
            }
        }
    }

    fn resolve_named<T: FromSql>(
        &self,
        query: &str,
        resource: Resource,
        noun: &str,
        target: &str,
    ) -> Result<(T, String)> {
        let mut found: Vec<(T, String)> = records::rows(
            &self.connection,
            query,
            params![target, self.scope.glob()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        match found.len() {
            0 => Err(StoreError::missing(resource, target)),
            1 => Ok(found.remove(0)),
            _ => Err(StoreError::conflict(format!(
                "several {noun}s are named {target}; use the {noun}'s ID"
            ))),
        }
    }

    // Whether `granter` may grant `role` on the object: it needs
    // `access.write` there, and either holds every action of the role there
    // or holds `access.write` on the cluster.
    pub fn may_grant(
        &self,
        granter: Option<Holder<'_>>,
        role: &str,
        resolved: &Resolved,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.snapshot()?;
        let Some(granter) = granter else {
            return Ok(true);
        };

        let role = find_role(&tx, resolved.project, role)?;
        let write = Action::new(ObjectKind::Access, Verb::Write);
        let held = patterns(&tx, granter, &resolved.object, resolved.project, now)?;
        if !held.iter().any(|pattern| pattern.matches(write)) {
            return Ok(false);
        }

        if holds(&tx, granter, write, &Object::cluster(), None, now)? {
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
        let removed = records::execute(
            &tx,
            DELETE_RELATIONSHIP,
            params![
                object.kind.as_str(),
                object.id,
                role,
                subject.kind().as_str(),
                subject.id()
            ],
        )?;
        if removed == 0 {
            return Err(StoreError::missing(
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
        subject_held(&self.connection, subject, now)
    }

    // Relationships in the scope's projects, or in every project and on the
    // cluster.
    pub fn relationships(&self, scope: Scope, now: UnixMillis) -> Result<Vec<Relationship>> {
        records::list(&self.connection, IN_PROJECT, params![scope.glob(), now])
    }

    // The roles grants in `owner`, or on the cluster, may name.
    pub fn roles(&self, owner: Option<ProjectId>) -> Result<Vec<Role>> {
        let tx = self.connection.snapshot()?;
        let path = path(&tx, owner)?;
        Ok(Roles::load(&tx)?
            .0
            .into_values()
            .filter(|role| role.owner.is_none_or(|owner| path.contains(&owner)))
            .collect())
    }

    pub fn find_role(&self, owner: Option<ProjectId>, name: &str) -> Result<Role> {
        find_role(&self.connection, owner, name)
    }

    pub fn put_role(&mut self, owner: Option<ProjectId>, role: &Role) -> Result<Role> {
        let role = Role {
            owner,
            ..role.clone()
        };
        let tx = self.connection.write()?;
        if Role::get_built_in(&role.name).is_some() {
            return Err(StoreError::conflict(format!(
                "{} is a built-in role and cannot change",
                role.name
            )));
        }

        let column = owner_column(owner);
        let exists = records::get::<Role>(&tx, ROLE, params![column, role.name])?.is_some();
        if !exists {
            records::ensure_capacity(&tx, ROLE_COUNT, [&column], MAX_ROLES, || {
                StoreError::quota_exceeded(format!(
                    "a project or the cluster holds at most {MAX_ROLES} custom roles"
                ))
            })?;
        }

        records::execute(
            &tx,
            PUT_ROLE,
            params![column, role.name, records::encode(&role)?],
        )?;
        tx.commit()?;
        Ok(role)
    }

    pub fn remove_role(&mut self, owner: Option<ProjectId>, name: &str) -> Result<Role> {
        let tx = self.connection.write()?;
        if Role::get_built_in(name).is_some() {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in role and cannot be removed"
            )));
        }

        let column = owner_column(owner);
        let role: Role = records::get(&tx, ROLE, params![column, name])?
            .ok_or_else(|| StoreError::missing(Resource::Role, name))?;
        let scope = owner.and_then(|owner| Scope::Subtree(owner).glob());
        if records::exists(&tx, ROLE_IN_USE, params![name, scope])? {
            return Err(StoreError::conflict(format!(
                "role {name} is still granted; revoke it first"
            )));
        }

        records::execute(&tx, DELETE_ROLE, params![column, name])?;
        tx.commit()?;
        Ok(role)
    }
}

#[cfg(test)]
mod tests;
