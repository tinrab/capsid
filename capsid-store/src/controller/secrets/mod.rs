use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{
    Context, Keyring, LaunchEnvironment, MAX_SECRET_BYTES, SealingKey, Value,
};
use capsid_model::{
    ProjectId, RequestId, SECRET_NAME, SecretBindings, SecretReference, api::SecretMetadata,
    validate_secret_bindings,
};
use capsid_protocol::ProcessSettings;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore,
        keyring::{current_project_key, project_key},
    },
    receipts::{self, RequestKind},
    scope::Scope,
};

const REVISION_ENVELOPE: &str = "
    SELECT s.project, r.generation, r.envelope FROM managed_secret_revisions r
    JOIN managed_secrets s ON s.id = r.secret
    WHERE r.secret = ?1 AND r.revision = ?2
        AND (?3 IS NULL OR s.project IN (SELECT id FROM projects WHERE ancestry GLOB ?3))";

const PUT_SECRET: &str = "
    INSERT INTO managed_secrets (id, name, revision, project) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET revision = excluded.revision";

const METADATA: &str = "SELECT id, revision FROM managed_secrets WHERE name = ?1 AND project = ?2";

const LIST: &str = "
    SELECT project, name, id, revision FROM managed_secrets
    WHERE ?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1) ORDER BY name";

// What still names a secret, by kind: a query for up to ten records of the
// project ?1 whose record holds the secret's ID ?2. A secret's ID is a UUID, so
// a match in the record text is a reference. Every revision of a live
// workload counts, since a rollback can return to it.
const USERS: [(&str, &str); 7] = [
    (
        "instances",
        "SELECT COALESCE(name, id) FROM instances
        WHERE project = ?1 AND state <> 'removed' AND instr(record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
    (
        "pending runs",
        "SELECT COALESCE(name, request) FROM run_intents
        WHERE project = ?1 AND json_extract(record, '$.state.kind') = 'pending'
            AND instr(record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
    (
        "workloads",
        "SELECT DISTINCT COALESCE(w.name, w.id) FROM workloads w
        JOIN workload_revisions r ON r.workload = w.id
        WHERE w.project = ?1 AND w.state <> 'removed' AND instr(r.record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
    (
        "pools",
        "SELECT name FROM sandbox_pools
        WHERE project = ?1 AND name IS NOT NULL AND instr(record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
    (
        "durable classes",
        "SELECT COALESCE(name, id) FROM durable_classes
        WHERE project = ?1 AND state <> 'removed' AND instr(record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
    (
        "scripts",
        "SELECT DISTINCT COALESCE(s.name, s.id) FROM scripts s
        JOIN script_versions v ON v.script = s.id
        WHERE s.project = ?1 AND s.state <> 'removed' AND instr(v.record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
    (
        "egress policies",
        "SELECT c.name FROM egress_catalog c
        JOIN egress_revisions r ON r.id = c.id AND r.revision = c.revision
        WHERE c.project = ?1 AND c.name IS NOT NULL AND instr(r.record, ?2) > 0
        ORDER BY 1 LIMIT 10",
    ),
];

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
    let row = connection
        .prepare_cached(METADATA)?
        .query_row(params![name, project], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .optional()?;
    row.map(|(id, revision)| stored_metadata(project, name.to_owned(), id, revision))
        .transpose()
}

fn stored_metadata(
    project: ProjectId,
    name: String,
    id: String,
    revision: i64,
) -> Result<SecretMetadata> {
    Ok(SecretMetadata {
        project,
        name,
        reference: SecretReference {
            id: Uuid::parse_str(&id).map_err(|_| StoreError::corrupt("secret identity"))?,
            revision: NonZeroU64::new(records::unsigned(revision)?)
                .ok_or_else(|| StoreError::corrupt("secret revision"))?,
        },
    })
}

// A secret outside the scope is unavailable.
fn resolve(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    scope: Scope,
    reference: SecretReference,
) -> Result<Value> {
    let (project, generation, envelope) = connection
        .prepare_cached(REVISION_ENVELOPE)?
        .query_row(
            params![
                reference.id.to_string(),
                records::signed(reference.revision.get())?,
                scope.glob()
            ],
            |row| {
                Ok((
                    row.get::<_, ProjectId>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::conflict("managed secret revision is unavailable"))?;
    let generation = records::unsigned(generation)?;
    Ok(
        project_key(connection, root, authority, project, generation)?.open(
            Context::value(
                authority,
                project.as_uuid(),
                reference.id,
                reference.revision.get(),
                generation,
            )?,
            &envelope,
        )?,
    )
}

impl ControllerStore {
    // Secrets resolve in the instance's project, whoever asks.
    pub fn resolve_secret_environment(
        &self,
        keyring: &Keyring,
        project: ProjectId,
        bindings: &SecretBindings,
        ordinary: &BTreeMap<String, String>,
        argv: &[String],
        settings: &ProcessSettings,
    ) -> Result<LaunchEnvironment> {
        let environment = self.secret_values(keyring, project, bindings, ordinary)?;
        environment.validate_launch(argv, settings, &[])?;
        Ok(environment)
    }

    pub fn check_secret_bindings(
        &self,
        keyring: &Keyring,
        bindings: &SecretBindings,
        ordinary: &BTreeMap<String, String>,
    ) -> Result<()> {
        // A request's records go to `project()`, so its secrets must be there.
        self.secret_values(keyring, self.project(), bindings, ordinary)
            .map(drop)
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
            for (name, reference) in bindings {
                let value = resolve(
                    &self.connection,
                    &root,
                    authority,
                    Scope::Project(project),
                    *reference,
                )?;
                environment.insert_secret(name, value.expose())?;
            }
        }
        Ok(environment)
    }

    pub fn list_secrets(&self) -> Result<Vec<SecretMetadata>> {
        let rows = self
            .connection
            .prepare_cached(LIST)?
            .query_map([self.scope.glob()], |row| {
                Ok((
                    row.get::<_, ProjectId>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(project, name, id, revision)| stored_metadata(project, name, id, revision))
            .collect()
    }

    pub fn put_secret(
        &mut self,
        request: RequestId,
        keyring: &Keyring,
        name: &str,
        expected: Option<SecretReference>,
        plaintext: &[u8],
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
                .ok_or_else(|| StoreError::corrupt("secret revision"))?,
        };
        let result = SecretMetadata {
            project,
            name: name.to_owned(),
            reference,
        };
        let stored_revision = records::signed(revision)?;
        let (generation, key) = current_project_key(&tx, &root, authority, project)?;
        let envelope = key.seal(
            Context::value(authority, project.as_uuid(), id, revision, generation)?,
            plaintext,
        )?;

        tx.prepare_cached(PUT_SECRET)?.execute(params![
            id.to_string(),
            name,
            stored_revision,
            project
        ])?;
        tx.prepare_cached(INSERT_REVISION)?.execute(params![
            id.to_string(),
            stored_revision,
            records::signed(generation)?,
            envelope
        ])?;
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
        )?;
        tx.commit()?;
        Ok(result)
    }

    // Removes a secret and its revisions once no instance binds it.
    pub fn remove_secret(&mut self, name: &str) -> Result<SecretMetadata> {
        let project = self.project();
        let tx = self.connection.write()?;
        let current = metadata(&tx, project, name)?
            .ok_or_else(|| StoreError::not_found(Resource::Secret, name))?;
        let id = current.reference.id.to_string();
        let mut users = Vec::new();
        for (kind, query) in USERS {
            let names: Vec<String> = records::values(&tx, query, params![project, id])?;
            if !names.is_empty() {
                users.push(format!("{kind} {}", names.join(", ")));
            }
        }

        if !users.is_empty() {
            return Err(StoreError::conflict(format!(
                "secret {name} is still used by {}; remove them or bind another secret first",
                users.join("; ")
            )));
        }

        tx.prepare_cached(DELETE_REVISIONS)?.execute([&id])?;
        tx.prepare_cached(DELETE_SECRET)?.execute([&id])?;
        tx.commit()?;
        Ok(current)
    }

    pub fn get_secret(&self, name: &str) -> Result<Option<SecretMetadata>> {
        SECRET_NAME.validate(name)?;
        metadata(&self.connection, self.project(), name)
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
