pub(crate) mod rewrap;

use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{
    Context, Keyring, LaunchEnvironment, MAX_SECRET_BYTES, SealingKey, Value,
};
use capsid_model::{
    Instance, ProjectId, RequestId, SECRET_NAME, SecretBindings, SecretReference, WorkloadId,
    api::{Dependents, SecretInspection, SecretMetadata},
    time::UnixMillis,
    validate_secret_bindings,
};
use capsid_protocol::secrets::{
    HeldSecret, SecretBinding, SecretValue, SecretValues, SecretsRequest,
    validate_environment_value,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore,
        keyring::{current_project_key, project_key},
        pools,
        projects::{self, path_ids},
        workloads::restart_for_secret,
    },
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const REVISION_ENVELOPE: &str = concat!(
    "
    SELECT s.project, r.generation, r.envelope FROM managed_secret_revisions r
    JOIN managed_secrets s ON s.id = r.secret
    WHERE r.secret = ?1 AND r.revision = ?2
        AND (",
    in_scope!("s.project", "?3"),
    ")"
);

const PUT_SECRET: &str = "
    INSERT INTO managed_secrets (id, name, revision, project) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET revision = excluded.revision";

const METADATA: &str =
    "SELECT id, revision, shared FROM managed_secrets WHERE name = ?1 AND project = ?2";

const SHARE: &str = "UPDATE managed_secrets SET shared = ?2 WHERE id = ?1";

// The projects below ?2, whose ancestry matches the subtree pattern ?1.
const BELOW: &str = "SELECT id FROM projects WHERE ancestry GLOB ?1 AND id <> ?2 ORDER BY path";

const LIST_SECRETS: &str = concat!(
    "
    SELECT project, name, id, revision, shared FROM managed_secrets
    WHERE ",
    in_scope!("?1"),
    " ORDER BY name"
);

// Whether a record binds the secret named ?2: a binding is the name, or the
// name followed by `@` or `:`, under a `secrets` map or its `environment` and
// `files` maps.
macro_rules! binds {
    () => {
        "instr(record, ?2) > 0 AND EXISTS (SELECT 1 FROM json_tree(record) b
            WHERE b.type = 'text'
                AND (b.path GLOB '*.secrets' OR b.path GLOB '*.secrets.environment'
                    OR b.path GLOB '*.secrets.files')
                AND (b.atom = ?2 OR substr(b.atom, 1, length(?2) + 1) IN (?2 || '@', ?2 || ':')))"
    };
}

// What still binds a secret, by kind: a query for up to ten records of the
// project ?1 that bind the secret named ?2. Every revision of a live workload
// counts, since a rollback can return to it.
const USERS: [(&str, &str); 9] = [
    (
        "log sinks",
        "SELECT json_extract(record, '$.url') FROM log_sinks
        WHERE project = ?1 AND EXISTS (
            SELECT 1 FROM json_each(record, '$.headers') WHERE value = ?2)",
    ),
    (
        "instances",
        concat!(
            "SELECT COALESCE(name, id) FROM instances
            WHERE project = ?1 AND state <> 'removed' AND ",
            binds!(),
            " ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "pending runs",
        concat!(
            "SELECT COALESCE(name, request) FROM run_intents
            WHERE project = ?1 AND json_extract(record, '$.state.kind') = 'pending'
                AND ",
            binds!(),
            " ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "workloads",
        concat!(
            "SELECT DISTINCT COALESCE(w.name, w.id) FROM workloads w
            JOIN workload_revisions r ON r.workload = w.id
            WHERE w.project = ?1 AND w.state <> 'removed' AND r.id IN (
                SELECT id FROM workload_revisions WHERE ",
            binds!(),
            ") ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "pools",
        concat!(
            "SELECT name FROM sandbox_pools
            WHERE project = ?1 AND name IS NOT NULL AND ",
            binds!(),
            " ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "functions",
        concat!(
            "SELECT DISTINCT f.name FROM functions f
            JOIN function_revisions r ON r.function = f.id
            WHERE f.project = ?1 AND f.name IS NOT NULL AND r.rowid IN (
                SELECT rowid FROM function_revisions WHERE ",
            binds!(),
            ") ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "durable classes",
        concat!(
            "SELECT COALESCE(name, id) FROM durable_classes
            WHERE project = ?1 AND state <> 'removed' AND ",
            binds!(),
            " ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "scripts",
        concat!(
            "SELECT DISTINCT COALESCE(s.name, s.id) FROM scripts s
            JOIN script_versions v ON v.script = s.id
            WHERE s.project = ?1 AND s.state <> 'removed' AND v.rowid IN (
                SELECT rowid FROM script_versions WHERE ",
            binds!(),
            ") ORDER BY 1 LIMIT 10"
        ),
    ),
    (
        "issuers",
        "SELECT name FROM issuers
        WHERE project = ?1 AND json_extract(record, '$.spec.admin_secret') = ?2
        ORDER BY 1 LIMIT 10",
    ),
];

// Egress brokers name a secret by its ID ?2, so a match in the record text is
// a reference.
const EGRESS_USERS: &str = "
    SELECT c.name FROM egress_catalog c
    JOIN egress_revisions r ON r.id = c.id AND r.revision = c.revision
    WHERE c.project = ?1 AND c.name IS NOT NULL AND instr(r.record, ?2) > 0
    ORDER BY 1 LIMIT 10";

// The live services of the project ?1 whose current revision binds the
// secret named ?2, in any way.
const BINDING_SERVICES: &str = concat!(
    "SELECT w.id FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision
    WHERE w.project = ?1 AND w.state <> 'removed' AND w.job IS NULL AND r.id IN (
        SELECT id FROM workload_revisions WHERE ",
    binds!(),
    ") ORDER BY w.id"
);

const DELETE_SECRET: &str = "DELETE FROM managed_secrets WHERE id = ?1";

const DELETE_REVISIONS: &str = "DELETE FROM managed_secret_revisions WHERE secret = ?1";

const INSERT_REVISION: &str = "
    INSERT INTO managed_secret_revisions (secret, revision, generation, envelope)
    VALUES (?1, ?2, ?3, ?4)";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    expected: Option<SecretReference>,
    result: SecretMetadata,
}

pub(crate) fn metadata(
    connection: &Connection,
    project: ProjectId,
    name: &str,
) -> Result<Option<SecretMetadata>> {
    let row = records::row(connection, METADATA, params![name, project], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?, row.get(2)?))
    })?;
    row.map(|(id, revision, shared)| {
        stored_metadata(project, name.to_owned(), id, revision, shared)
    })
    .transpose()
}

fn stored_metadata(
    project: ProjectId,
    name: String,
    id: String,
    revision: u64,
    shared: bool,
) -> Result<SecretMetadata> {
    Ok(SecretMetadata {
        project,
        name,
        reference: SecretReference {
            id: Uuid::parse_str(&id)
                .map_err(|_| StoreError::corrupt("stored secret identity is corrupt"))?,
            revision: NonZeroU64::new(revision)
                .ok_or_else(|| StoreError::corrupt("stored secret revision is corrupt"))?,
        },
        shared,
    })
}

// The secret a binding by `name` in `project` takes: the project's own, else
// the nearest one that a project above shares.
fn inherited(
    connection: &Connection,
    project: ProjectId,
    name: &str,
) -> Result<Option<SecretMetadata>> {
    for level in path_ids(connection, project)?.into_iter().rev() {
        if let Some(found) = metadata(connection, level, name)?
            && (level == project || found.shared)
        {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

// The projects below the secret's own whose bindings by its name take it.
fn heirs(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<ProjectId>> {
    if !secret.shared {
        return Ok(Vec::new());
    }

    let below: Vec<ProjectId> = records::values(
        connection,
        BELOW,
        params![Scope::Subtree(secret.project).glob(), secret.project],
    )?;
    let mut heirs = Vec::new();
    for project in below {
        if inherited(connection, project, &secret.name)?
            .is_some_and(|found| found.reference.id == secret.reference.id)
        {
            heirs.push(project);
        }
    }
    Ok(heirs)
}

// A secret outside the scope is unavailable.
fn resolve(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    scope: Scope,
    reference: SecretReference,
) -> Result<Value> {
    let (project, generation, envelope) = records::row(
        connection,
        REVISION_ENVELOPE,
        params![reference.id.to_string(), reference.revision, scope.glob()],
        |row| {
            Ok((
                row.get::<_, ProjectId>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, Vec<u8>>(2)?,
            ))
        },
    )?
    .ok_or_else(|| StoreError::conflict("managed secret revision is unavailable"))?;
    let context = Context::value(
        authority,
        project.as_uuid(),
        reference.id,
        reference.revision.get(),
        generation,
    )?;
    let key = project_key(connection, root, authority, project, generation)?;
    Ok(key.open(context, &envelope)?)
}

// The newest value of the project's secret named `name`.
pub(crate) fn open_secret(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    project: ProjectId,
    name: &str,
) -> Result<Value> {
    let current = metadata(connection, project, name)?.ok_or_else(|| {
        StoreError::conflict(format!("secret {name} does not exist in the project"))
    })?;
    resolve(
        connection,
        root,
        authority,
        Scope::Project(project),
        current.reference,
    )
}

// The stored revision a binding in `project` takes, of the secret its name
// resolves to there, with that secret's project: the revision it names, or
// the newest.
fn bound(
    connection: &Connection,
    project: ProjectId,
    binding: &SecretBinding,
) -> Result<(ProjectId, SecretReference)> {
    let current = inherited(connection, project, &binding.secret)?.ok_or_else(|| {
        StoreError::conflict(format!(
            "secret {} does not exist in the project or one above that shares it",
            binding.secret
        ))
    })?;
    let reference = match binding.revision {
        Some(revision) if revision > current.reference.revision => {
            return Err(StoreError::conflict(format!(
                "secret {} has no revision {revision}",
                binding.secret
            )));
        }
        Some(revision) => SecretReference {
            id: current.reference.id,
            revision,
        },
        None => current.reference,
    };
    Ok((current.project, reference))
}

// What binds the secret, in its own project and, by path, in the projects
// below that take it.
fn users(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<Dependents>> {
    let id = secret.reference.id.to_string();
    let mut users = binders(connection, secret.project, &secret.name, None)?;
    let names: Vec<String> =
        records::values(connection, EGRESS_USERS, params![secret.project, id])?;
    if !names.is_empty() {
        users.push(Dependents {
            kind: "egress policies".to_owned(),
            names,
        });
    }

    users.extend(heir_users(connection, secret)?);
    Ok(users)
}

// The services below that restart when the secret they take changes.
fn heir_services(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<WorkloadId>> {
    let mut services = Vec::new();
    for heir in heirs(connection, secret)? {
        services.extend(records::values::<WorkloadId>(
            connection,
            BINDING_SERVICES,
            params![heir, secret.name],
        )?);
    }
    Ok(services)
}

// What binds the secret in the projects below that take it.
fn heir_users(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<Dependents>> {
    let mut users = Vec::new();
    for heir in heirs(connection, secret)? {
        let path = projects::find(connection, heir)?.path;
        users.extend(binders(connection, heir, &secret.name, Some(&path))?);
    }
    Ok(users)
}

// The records of `project` that bind a secret by `name`, named by `path`
// when the project is another than the secret's.
fn binders(
    connection: &Connection,
    project: ProjectId,
    name: &str,
    path: Option<&str>,
) -> Result<Vec<Dependents>> {
    let mut users = Vec::new();
    for (kind, query) in USERS {
        let names: Vec<String> = records::values(connection, query, params![project, name])?;
        if !names.is_empty() {
            users.push(Dependents {
                kind: kind.to_owned(),
                names: match path {
                    Some(path) => names.iter().map(|name| format!("{path}/{name}")).collect(),
                    None => names,
                },
            });
        }
    }
    Ok(users)
}

fn described(users: &[Dependents]) -> String {
    users
        .iter()
        .map(|used| format!("{} {}", used.kind, used.names.join(", ")))
        .collect::<Vec<_>>()
        .join("; ")
}

impl ControllerStore {
    // Checks that each binding names a secret of the request's project, or one
    // shared from above, and a revision it has; the values are read only when
    // an attempt asks.
    pub fn check_secret_bindings<'a>(
        &self,
        bindings: impl IntoIterator<Item = &'a SecretBinding>,
    ) -> Result<()> {
        let project = self.project();
        for binding in bindings {
            SECRET_NAME.validate(&binding.secret)?;
            bound(&self.connection, project, binding)?;
        }
        Ok(())
    }

    // The values of the instance's bindings that differ from what the
    // attempt already has, keyed by selector.
    pub fn deliver_secrets(
        &self,
        keyring: &Keyring,
        instance: &Instance,
        request: &SecretsRequest,
    ) -> Result<SecretValues> {
        let secrets = pools::delivered_secrets(&self.connection, instance)?;
        let mut values = BTreeMap::new();
        // Opening a value needs the keyring, which an unchanged revision does not.
        let mut opener = None;
        for binding in secrets.bindings() {
            let selector = binding.selector();
            if values.contains_key(&selector) {
                continue;
            }

            let (owner, reference) = bound(&self.connection, instance.project, binding)?;
            let held = HeldSecret {
                id: reference.id,
                revision: reference.revision,
            };
            if request.known.get(&selector) == Some(&held) {
                continue;
            }

            let (root, authority) = match &opener {
                Some(opener) => opener,
                None => opener.insert((keyring.root()?, self.authority_epoch()?.uuid())),
            };
            let value = resolve(
                &self.connection,
                root,
                *authority,
                Scope::Project(owner),
                reference,
            )?;
            if secrets
                .environment
                .values()
                .any(|bound| bound.selector() == selector)
            {
                validate_environment_value(value.expose())
                    .map_err(|error| StoreError::invalid(format!("secret {selector}: {error}")))?;
            }

            values.insert(
                selector,
                SecretValue {
                    held,
                    value: value.expose().to_vec(),
                },
            );
        }
        Ok(SecretValues { values })
    }

    pub(crate) fn secret_values(
        &self,
        keyring: &Keyring,
        project: ProjectId,
        bindings: &SecretBindings,
        ordinary: &BTreeMap<String, String>,
    ) -> Result<LaunchEnvironment> {
        validate_secret_bindings(bindings, ordinary)?;
        let mut environment = LaunchEnvironment::new(ordinary);
        if !bindings.is_empty() {
            let root = keyring.root()?;
            let authority = self.authority_epoch()?.uuid();
            for (name, binding) in bindings {
                let (owner, reference) = bound(&self.connection, project, binding)?;
                let value = resolve(
                    &self.connection,
                    &root,
                    authority,
                    Scope::Project(owner),
                    reference,
                )?;
                environment.insert_secret(name, value.expose())?;
            }
        }
        Ok(environment)
    }

    pub fn list_secrets(&self) -> Result<Vec<SecretMetadata>> {
        let rows = records::rows(&self.connection, LIST_SECRETS, [self.scope.glob()], |row| {
            Ok((
                row.get::<_, ProjectId>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, u64>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })?;
        rows.into_iter()
            .map(|(project, name, id, revision, shared)| {
                stored_metadata(project, name, id, revision, shared)
            })
            .collect()
    }

    pub fn put_secret(
        &mut self,
        request: RequestId,
        keyring: &Keyring,
        name: &str,
        expected: Option<SecretReference>,
        plaintext: &[u8],
        wall: UnixMillis,
    ) -> Result<SecretMetadata> {
        let project = self.project();
        SECRET_NAME.validate(name)?;
        if plaintext.len() > MAX_SECRET_BYTES {
            return Err(StoreError::invalid("secret exceeds 64 KiB"));
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        if let Some(receipt) =
            receipts::get::<Receipt>(&tx, self.scope, RequestKind::ManagedSecret, request)?
        {
            if receipt.result.name != name
                || receipt.expected != expected
                || !resolve(
                    &tx,
                    &root,
                    authority,
                    Scope::Project(project),
                    receipt.result.reference,
                )?
                .matches(plaintext)
            {
                return Err(RequestKind::ManagedSecret.reused());
            }
            return Ok(receipt.result);
        }

        let current = metadata(&tx, project, name)?;
        let shared = current.as_ref().is_some_and(|current| current.shared);
        let (id, revision) = match (current, expected) {
            (None, None) => (Uuid::new_v4(), 1),
            (Some(current), Some(expected)) if current.reference == expected => {
                let next = records::next_sequence(expected.revision.get(), "secret revision")?;
                (expected.id, next)
            }
            _ => {
                return Err(StoreError::conflict(
                    "secret current revision does not match the update precondition",
                ));
            }
        };
        let reference = SecretReference {
            id,
            revision: NonZeroU64::new(revision)
                .ok_or_else(|| StoreError::corrupt("stored secret revision is corrupt"))?,
        };
        let result = SecretMetadata {
            project,
            name: name.to_owned(),
            reference,
            shared,
        };
        let (generation, key) = current_project_key(&tx, &root, authority, project)?;
        let envelope = key.seal(
            Context::value(authority, project.as_uuid(), id, revision, generation)?,
            plaintext,
        )?;

        records::execute(
            &tx,
            PUT_SECRET,
            params![id.to_string(), name, revision, project],
        )?;
        records::execute(
            &tx,
            INSERT_REVISION,
            params![id.to_string(), revision, generation, envelope],
        )?;
        let receipt = Receipt {
            expected,
            result: result.clone(),
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::ManagedSecret,
            request,
            &receipt,
            wall,
        )?;
        let mut following: Vec<WorkloadId> =
            records::values(&tx, BINDING_SERVICES, params![project, name])?;
        following.extend(heir_services(&tx, &result)?);
        restart_for_secret(&tx, &following, name, wall)?;
        tx.secret_changed();
        tx.commit()?;
        Ok(result)
    }

    // Removes a secret and its revisions once nothing binds it.
    pub fn remove_secret(&mut self, name: &str) -> Result<SecretMetadata> {
        let project = self.project();
        let tx = self.connection.write()?;
        let current = metadata(&tx, project, name)?
            .ok_or_else(|| StoreError::missing(Resource::Secret, name))?;
        let users = users(&tx, &current)?;
        if !users.is_empty() {
            return Err(StoreError::conflict(format!(
                "secret {name} is still used by {}; remove them or bind another secret first",
                described(&users)
            )));
        }

        let id = current.reference.id.to_string();
        records::execute(&tx, DELETE_REVISIONS, [&id])?;
        records::execute(&tx, DELETE_SECRET, [&id])?;
        tx.commit()?;
        Ok(current)
    }

    // Lets the projects below bind the secret by name, or no longer, which is
    // refused while a binding below takes it. Bindings below that took a secret
    // of the same name from further above take this one from then on.
    pub fn share_secret(
        &mut self,
        name: &str,
        shared: bool,
        wall: UnixMillis,
    ) -> Result<SecretMetadata> {
        let project = self.project();
        let tx = self.connection.write()?;
        let mut current = metadata(&tx, project, name)?
            .ok_or_else(|| StoreError::missing(Resource::Secret, name))?;
        if current.shared == shared {
            return Ok(current);
        }

        if !shared {
            let users = heir_users(&tx, &current)?;
            if !users.is_empty() {
                return Err(StoreError::conflict(format!(
                    "secret {name} is still used below by {}",
                    described(&users)
                )));
            }
        }

        current.shared = shared;
        records::execute(
            &tx,
            SHARE,
            params![current.reference.id.to_string(), shared],
        )?;
        restart_for_secret(&tx, &heir_services(&tx, &current)?, name, wall)?;
        tx.secret_changed();
        tx.commit()?;
        Ok(current)
    }

    pub fn get_secret(&self, name: &str) -> Result<Option<SecretMetadata>> {
        SECRET_NAME.validate(name)?;
        metadata(&self.connection, self.project(), name)
    }

    pub fn inspect_secret(&self, name: &str) -> Result<SecretInspection> {
        let metadata = self
            .get_secret(name)?
            .ok_or_else(|| StoreError::missing(Resource::Secret, name))?;
        Ok(SecretInspection {
            users: users(&self.connection, &metadata)?,
            metadata,
        })
    }

    pub fn resolve_secret(
        &self,
        keyring: &Keyring,
        scope: Scope,
        reference: SecretReference,
    ) -> Result<Value> {
        resolve(
            &self.connection,
            &keyring.root()?,
            self.authority_epoch()?.uuid(),
            scope,
            reference,
        )
    }
}

#[cfg(test)]
mod tests;
