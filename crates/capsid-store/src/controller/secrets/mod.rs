pub(crate) mod rewrap;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{
    Context, Keyring, LaunchEnvironment, MAX_SECRET_BYTES, SealingKey, Value,
};
use capsid_model::{
    AuthorityEpoch, Instance, ProjectId, RequestId, SECRET_NAME, SecretBindings, SecretId,
    SecretName, SecretReference, WorkloadId,
    api::{Dependents, SecretInspection, SecretMetadata},
    project::Limit,
    time::UnixMillis,
    validate_secret_bindings,
};
use capsid_protocol::secrets::{
    HeldSecret, SecretBinding, SecretValue, SecretValues, SecretsRequest,
    validate_environment_value,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        bindings::{self, Bound},
        checkpoints,
        keyring::{current_project_key, project_key},
        pools,
        projects::{self, path_ids, quota},
        workloads::restart_for_secret,
    },
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const ENVELOPE_BY_REVISION: &str = concat!(
    "
    SELECT s.project, r.generation, r.envelope FROM managed_secret_revisions r
    JOIN managed_secrets s ON s.id = r.secret
    WHERE r.secret = ?1 AND r.revision = ?2
        AND (",
    in_scope!("s.project", "?3"),
    ")"
);

const REVISION_EXISTS: &str = "
    SELECT EXISTS(SELECT 1 FROM managed_secret_revisions WHERE secret = ?1 AND revision = ?2)";

const PUT_SECRET: &str = "
    INSERT INTO managed_secrets (id, name, revision, project) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET revision = excluded.revision";

const SECRET_BY_NAME: &str =
    "SELECT id, revision, shared FROM managed_secrets WHERE name = ?1 AND project = ?2";

const NEWEST_REVISION: &str = "SELECT revision FROM managed_secrets WHERE id = ?1";

const SECRET_SHARED: &str = "SELECT name, shared FROM managed_secrets WHERE id = ?1";

const UPDATE_SECRET_SHARED: &str = "UPDATE managed_secrets SET shared = ?2 WHERE id = ?1";

// The projects below ?2, whose ancestry matches the subtree pattern ?1.
const LIST_PROJECTS_BELOW: &str =
    "SELECT id FROM projects WHERE ancestry GLOB ?1 AND id <> ?2 ORDER BY path";

const LIST_SECRETS: &str = concat!(
    "
    SELECT project, name, id, revision, shared FROM managed_secrets
    WHERE ",
    in_scope!("?1"),
    " ORDER BY name"
);

const DELETE_SECRET: &str = "DELETE FROM managed_secrets WHERE id = ?1";

const DELETE_REVISIONS: &str = "DELETE FROM managed_secret_revisions WHERE secret = ?1";

const DELETE_REVISION: &str =
    "DELETE FROM managed_secret_revisions WHERE secret = ?1 AND revision = ?2";

// The newest revisions a secret keeps. An older one stays while a binding
// names it.
const MAX_REVISIONS: u64 = 16;

const LIST_OLD_REVISIONS: &str = "
    SELECT revision FROM managed_secret_revisions WHERE secret = ?1 AND revision <= ?2";

// Whether a record names the pinned selector ?1, alone or with what to do on a
// change. A secret of the same name in another project counts too, which only
// keeps a revision longer.
macro_rules! pins {
    ($table:literal) => {
        concat!(
            "EXISTS(SELECT 1 FROM ",
            $table,
            " WHERE instr(record, '\"' || ?1 || '\"') > 0
                OR instr(record, '\"' || ?1 || ':') > 0)"
        )
    };
}

const REVISION_PINNED: &str = concat!(
    "SELECT ",
    pins!("instances"),
    " OR ",
    pins!("run_intents"),
    " OR ",
    pins!("workload_revisions"),
    " OR ",
    pins!("sandbox_pools"),
    " OR ",
    pins!("function_revisions"),
    " OR ",
    pins!("durable_classes"),
    " OR ",
    pins!("script_versions"),
);

const INSERT_REVISION: &str = "
    INSERT INTO managed_secret_revisions (secret, revision, generation, envelope)
    VALUES (?1, ?2, ?3, ?4)";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    expected: Option<SecretReference>,

    result: SecretMetadata,
}

pub(crate) fn get(
    connection: &Connection,
    project: ProjectId,
    name: &str,
) -> Result<Option<SecretMetadata>> {
    let row = records::row(connection, SECRET_BY_NAME, params![name, project], |row| {
        Ok((
            row.get::<_, SecretId>(0)?,
            row.get::<_, u64>(1)?,
            row.get(2)?,
        ))
    })?;
    row.map(|(id, revision, shared)| {
        Ok(SecretMetadata {
            project,
            name: name.to_owned(),
            reference: reference(id, revision)?,
            shared,
        })
    })
    .transpose()
}

pub(crate) fn find(
    connection: &Connection,
    project: ProjectId,
    name: &str,
) -> Result<SecretMetadata> {
    get(connection, project, name)?.ok_or_else(|| StoreError::missing(Resource::Secret, name))
}

fn reference(id: SecretId, revision: u64) -> Result<SecretReference> {
    Ok(SecretReference {
        id,
        revision: NonZeroU64::new(revision)
            .ok_or_else(|| StoreError::corrupt("stored secret revision is corrupt"))?,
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
        if let Some(found) = get(connection, level, name)?
            && (level == project || found.shared)
        {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

fn find_inherited(
    connection: &Connection,
    project: ProjectId,
    name: &SecretName,
) -> Result<SecretMetadata> {
    inherited(connection, project, name.as_str())?.ok_or_else(|| {
        StoreError::conflict(format!(
            "secret {name} does not exist in the project or one above that shares it"
        ))
    })
}

// The newest revision of a secret that launches of the project may use.
pub(crate) fn current(
    connection: &Connection,
    project: ProjectId,
    name: &SecretName,
) -> Result<SecretReference> {
    Ok(find_inherited(connection, project, name)?.reference)
}

pub(crate) fn newest(connection: &Connection, id: SecretId) -> Result<SecretReference> {
    let revision = records::value(connection, NEWEST_REVISION, [id])?
        .ok_or_else(|| StoreError::missing(Resource::Secret, id.to_string()))?;
    reference(id, revision)
}

// The projects below the secret's own whose bindings by its name take it.
fn heirs(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<ProjectId>> {
    if !secret.shared {
        return Ok(Vec::new());
    }

    let below: Vec<ProjectId> = records::values(
        connection,
        LIST_PROJECTS_BELOW,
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
    authority: AuthorityEpoch,
    scope: Scope,
    reference: SecretReference,
) -> Result<Value> {
    let (project, generation, envelope) = records::row(
        connection,
        ENVELOPE_BY_REVISION,
        params![reference.id, reference.revision, scope.glob()],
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
        project,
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
    authority: AuthorityEpoch,
    project: ProjectId,
    name: &str,
) -> Result<Value> {
    let current = get(connection, project, name)?.ok_or_else(|| {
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
    let current = find_inherited(connection, project, &binding.secret)?;
    let reference = match binding.revision {
        Some(revision) => {
            let id = current.reference.id;
            if !records::exists(connection, REVISION_EXISTS, params![id, revision])? {
                return Err(StoreError::conflict(format!(
                    "secret {} has no revision {revision}",
                    binding.secret
                )));
            }

            SecretReference { id, revision }
        }
        None => current.reference,
    };
    Ok((current.project, reference))
}

// The revisions that the bindings of a project take now, without those of
// secrets that it no longer sees.
pub(crate) fn revisions(
    connection: &Connection,
    project: ProjectId,
    bindings: &SecretBindings,
) -> Result<Vec<SecretReference>> {
    let mut taken = Vec::new();
    for binding in bindings.values() {
        if let Some(current) = inherited(connection, project, binding.secret.as_str())? {
            let SecretReference { id, revision } = current.reference;
            taken.push(SecretReference {
                id,
                revision: binding.revision.unwrap_or(revision),
            });
        }
    }
    Ok(taken)
}

fn bound_by(secret: &SecretMetadata) -> Bound<'_> {
    Bound::Secret(secret.reference.id)
}

// What binds the secret in the projects below that take it, by path.
fn heir_users(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<Dependents>> {
    let mut users = Vec::new();
    for heir in heirs(connection, secret)? {
        let path = projects::find(connection, heir)?.path;
        for mut used in bindings::dependents(connection, heir, bound_by(secret))? {
            for name in &mut used.names {
                *name = format!("{path}/{name}");
            }

            users.push(used);
        }
    }
    Ok(users)
}

fn ensure_no_heir_uses(connection: &Connection, secret: &SecretMetadata) -> Result<()> {
    let users = heir_users(connection, secret)?;
    if users.is_empty() {
        return Ok(());
    }
    Err(StoreError::conflict(format!(
        "secret {} is still used below by {}",
        secret.name,
        bindings::described(&users)
    )))
}

// The secrets that the memory or the disk of the instance may hold: those it was
// given, and those of the checkpoint it was forked from.
pub(crate) fn readable(connection: &Connection, instance: &Instance) -> Result<BTreeSet<SecretId>> {
    let mut held = instance.captured_secrets.clone();
    for binding in pools::delivered_secrets(connection, instance)?.bindings() {
        if let Some(found) = inherited(connection, instance.project, binding.secret.as_str())? {
            held.insert(found.reference.id);
        }
    }
    Ok(held)
}

// Refuses to share what holds a secret that the projects below may not read.
pub(crate) fn check_shared(connection: &Connection, held: &BTreeSet<SecretId>) -> Result<()> {
    let mut private = Vec::new();
    for id in held {
        match records::row(connection, SECRET_SHARED, [id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })? {
            Some((_, true)) => {}
            Some((name, false)) => private.push(name),
            None => private.push("one that was removed".to_owned()),
        }
    }

    if private.is_empty() {
        return Ok(());
    }
    Err(StoreError::conflict(format!(
        "the checkpoint may hold secrets that the projects below can't read: {}; share them \
         too, or capture a sandbox without them",
        private.join(", ")
    )))
}

fn ensure_no_shared_checkpoint_holds(
    connection: &Connection,
    secret: &SecretMetadata,
) -> Result<()> {
    let holders = checkpoints::shared_with_secret(connection, secret.reference.id)?;
    if holders.is_empty() {
        return Ok(());
    }

    let names: Vec<String> = holders
        .into_iter()
        .map(|record| record.name.unwrap_or_else(|| record.id.to_string()))
        .collect();
    Err(StoreError::conflict(format!(
        "projects below may fork checkpoints that hold secret {}: {}",
        secret.name,
        names.join(", ")
    )))
}

// The services below that restart when the secret they take changes.
fn heir_services(connection: &Connection, secret: &SecretMetadata) -> Result<Vec<WorkloadId>> {
    let mut services = Vec::new();
    for heir in heirs(connection, secret)? {
        services.extend(bindings::services(connection, heir, bound_by(secret))?);
    }
    Ok(services)
}

// Drops the revisions past the newest `MAX_REVISIONS` that nothing names.
fn prune_revisions(connection: &Connection, name: &str, newest: SecretReference) -> Result<()> {
    let id = newest.id;
    let last = newest.revision.get().saturating_sub(MAX_REVISIONS);
    let old: Vec<u64> = records::values(connection, LIST_OLD_REVISIONS, params![id, last])?;
    for revision in old {
        let selector = format!("{name}@{revision}");
        if !records::exists(connection, REVISION_PINNED, [selector])? {
            records::execute(connection, DELETE_REVISION, params![id, revision])?;
        }
    }
    Ok(())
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
                None => opener.insert((keyring.root()?, self.authority_epoch())),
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
                validate_environment_value(value.expose()).map_err(|error| {
                    StoreError::invalid(format!("secret {selector}")).with_source(error)
                })?;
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
            let authority = self.authority_epoch();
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
                row.get::<_, SecretId>(2)?,
                row.get::<_, u64>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })?;
        rows.into_iter()
            .map(|(project, name, id, revision, shared)| {
                Ok(SecretMetadata {
                    project,
                    name,
                    reference: reference(id, revision)?,
                    shared,
                })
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
        now: UnixMillis,
    ) -> Result<SecretMetadata> {
        let project = self.project();
        SECRET_NAME.validate(name)?;
        if plaintext.len() > MAX_SECRET_BYTES {
            return Err(StoreError::invalid(format!(
                "a secret holds at most {MAX_SECRET_BYTES} bytes"
            )));
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        if let Some(stored) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::ManagedSecret,
            request,
            |old: Receipt| {
                (old.result.name == name && old.expected == expected).then_some(old.result)
            },
        )? {
            // The receipt holds no digest of the value, so the stored one is
            // compared.
            let value = resolve(
                &tx,
                &root,
                authority,
                Scope::Project(project),
                stored.reference,
            )?;
            if !value.matches(plaintext) {
                return Err(RequestKind::ManagedSecret.reused());
            }
            return Ok(stored);
        }

        let current = get(&tx, project, name)?;
        let shared = current.as_ref().is_some_and(|current| current.shared);
        let (id, revision) = match (current, expected) {
            (None, None) => {
                quota::admit_record(&tx, self.home, project, Limit::Secrets)?;
                (SecretId::new(), 1)
            }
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
            Context::value(authority, project, id, revision, generation)?,
            plaintext,
        )?;

        records::execute(&tx, PUT_SECRET, params![id, name, revision, project])?;
        records::execute(
            &tx,
            INSERT_REVISION,
            params![id, revision, generation, envelope],
        )?;
        prune_revisions(&tx, name, reference)?;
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
            now,
        )?;
        let mut following = bindings::services(&tx, project, bound_by(&result))?;
        following.extend(heir_services(&tx, &result)?);
        restart_for_secret(&tx, &following, name, now)?;
        tx.secret_changed();
        tx.commit()?;
        Ok(result)
    }

    // Removes a secret and its revisions once nothing binds it.
    pub fn remove_secret(&mut self, name: &str) -> Result<SecretMetadata> {
        let project = self.project();
        let tx = self.connection.write()?;
        let current = find(&tx, project, name)?;
        bindings::ensure_unused(&tx, project, bound_by(&current))?;
        ensure_no_heir_uses(&tx, &current)?;
        ensure_no_shared_checkpoint_holds(&tx, &current)?;

        let id = current.reference.id;
        records::execute(&tx, DELETE_REVISIONS, [id])?;
        records::execute(&tx, DELETE_SECRET, [id])?;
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
        now: UnixMillis,
    ) -> Result<SecretMetadata> {
        let project = self.project();
        let tx = self.connection.write()?;
        let mut current = find(&tx, project, name)?;
        if current.shared == shared {
            return Ok(current);
        }

        if !shared {
            ensure_no_heir_uses(&tx, &current)?;
            ensure_no_shared_checkpoint_holds(&tx, &current)?;
        }

        current.shared = shared;
        records::update(
            &tx,
            UPDATE_SECRET_SHARED,
            params![current.reference.id, shared],
            Resource::Secret,
            name,
        )?;
        restart_for_secret(&tx, &heir_services(&tx, &current)?, name, now)?;
        tx.secret_changed();
        tx.commit()?;
        Ok(current)
    }

    pub fn inspect_secret(&self, name: &str) -> Result<SecretInspection> {
        let tx = self.connection.snapshot()?;
        let metadata = find(&tx, self.project(), name)?;
        let mut users = bindings::dependents(&tx, metadata.project, bound_by(&metadata))?;
        users.extend(heir_users(&tx, &metadata)?);
        Ok(SecretInspection { metadata, users })
    }

    pub(crate) fn resolve_secret(
        &self,
        keyring: &Keyring,
        scope: Scope,
        reference: SecretReference,
    ) -> Result<Value> {
        resolve(
            &self.connection,
            &keyring.root()?,
            self.authority_epoch(),
            scope,
            reference,
        )
    }
}

#[cfg(test)]
mod tests;
