mod grants;

use std::{mem, num::NonZeroU64};

use capsid_core::Category;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_egress::access::{Definition, Entry, Policy};
use capsid_model::{EgressPolicy, NAME, PolicyReference, ProjectId, RequestId, Valid, Validate};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    controller::ControllerStore,
    receipts::{self, RequestKind},
    scope::Scope,
};

const CURRENT: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name = ?1 AND c.project = ?2";

const ENTRIES: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name IS NOT NULL AND (?1 IS NULL OR c.name > ?1)
        AND (?2 IS NULL OR c.project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))
    ORDER BY c.name
    LIMIT 64";

const SECRET_REVISION_EXISTS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM managed_secret_revisions r JOIN managed_secrets s ON s.id = r.secret
        WHERE r.secret = ?1 AND r.revision = ?2 AND s.project = ?3
    )";

const PUT_CATALOG: &str = "
    INSERT INTO egress_catalog (id, name, revision, project) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET revision = excluded.revision";

const REVISION: &str = "
    SELECT r.record FROM egress_revisions r JOIN egress_catalog c ON c.id = r.id
    WHERE r.id = ?1 AND r.revision = ?2
        AND (?3 IS NULL OR c.project IN (SELECT id FROM projects WHERE ancestry GLOB ?3))";

const INSERT_REVISION: &str = "INSERT INTO egress_revisions VALUES (?1, ?2, ?3)";

const RELEASE_NAME: &str = "
    UPDATE egress_catalog SET name = NULL
    WHERE id = ?1 AND revision = ?2 AND name IS NOT NULL";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", deny_unknown_fields)]
enum Mutation {
    Put {
        name: String,
        expected: Option<PolicyReference>,
        definition: Box<Definition>,
    },
    Remove {
        reference: PolicyReference,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    mutation: Mutation,
    result: Entry,
}

// With a project, a revision another project owns is unavailable.
fn resolve(connection: &Connection, scope: Scope, reference: PolicyReference) -> Result<Entry> {
    let entry: Entry = records::get(
        connection,
        REVISION,
        params![
            reference.id.to_string(),
            records::signed(reference.revision.get())?,
            scope.glob()
        ],
    )?
    .ok_or_else(|| StoreError::conflict("network catalogue revision unavailable"))?;
    entry
        .definition
        .validate()
        .map_err(|_| StoreError::corrupt("stored network catalogue revision is corrupt"))?;
    if entry.reference != reference {
        return Err(StoreError::corrupt(
            "network catalogue revision identity mismatch",
        ));
    }
    Ok(entry)
}

// A revision in any project, for the controller's own work.
pub(crate) fn resolve_any(connection: &Connection, reference: PolicyReference) -> Result<Entry> {
    resolve(connection, Scope::All, reference)
}

// A request that names a revision reads a missing one, or another project's,
// as not found; specs that pin one see it as unavailable.
fn named(connection: &Connection, scope: Scope, reference: PolicyReference) -> Result<Entry> {
    match resolve(connection, scope, reference) {
        Err(error) if error.category() == Category::Conflict => Err(StoreError::missing(
            Resource::EgressRevision,
            reference.to_string(),
        )),
        result => result,
    }
}

pub(crate) fn validate_selection(
    connection: &Connection,
    project: ProjectId,
    selection: EgressPolicy,
) -> Result<()> {
    if let Some(reference) = selection.policy() {
        let Definition::Policy(policy) =
            resolve(connection, Scope::Project(project), reference)?.definition
        else {
            return Err(StoreError::conflict(
                "restricted and brokered egress require a policy revision, not a broker route",
            ));
        };
        validate_brokers(connection, Scope::Project(project), &policy)?;
    }
    Ok(())
}

fn validate_brokers(connection: &Connection, scope: Scope, policy: &Policy) -> Result<()> {
    for reference in policy.brokers.values() {
        if !matches!(
            resolve(connection, scope, *reference)?.definition,
            Definition::Broker(_)
        ) {
            return Err(StoreError::conflict(
                "restricted broker selection must reference a broker route",
            ));
        }
    }
    Ok(())
}

// The reference a put writes: a new policy for a new name, or the next
// revision of the expected current one, which keeps its kind.
fn next_reference(
    current: Option<Entry>,
    expected: Option<PolicyReference>,
    definition: &Definition,
) -> Result<PolicyReference> {
    match (current, expected) {
        (None, None) => Ok(PolicyReference {
            id: Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        }),
        (Some(entry), Some(expected)) if entry.reference == expected => {
            if mem::discriminant(&entry.definition) != mem::discriminant(definition) {
                return Err(StoreError::conflict(
                    "network catalogue kind cannot change across revisions",
                ));
            }

            let next = records::next_sequence(expected.revision.get(), "network revision")?;
            Ok(PolicyReference {
                id: expected.id,
                revision: NonZeroU64::new(next)
                    .ok_or_else(|| StoreError::corrupt("stored network revision is corrupt"))?,
            })
        }
        _ => Err(StoreError::conflict(
            "network revision precondition does not match",
        )),
    }
}

fn current(connection: &Connection, project: ProjectId, name: &str) -> Result<Option<Entry>> {
    records::get(connection, CURRENT, params![name, project])
}

fn previous(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    mutation: &Mutation,
) -> Result<Option<Entry>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Egress,
        request,
        |old: Receipt| (old.mutation == *mutation).then_some(old.result),
    )
}

impl ControllerStore {
    pub fn list_egress_entries(&self, after: Option<&str>) -> Result<Vec<Entry>> {
        records::list(&self.connection, ENTRIES, params![after, self.scope.glob()])
    }

    pub fn put_egress(
        &mut self,
        request: RequestId,
        name: &str,
        expected: Option<PolicyReference>,
        definition: Valid<Definition>,
    ) -> Result<Entry> {
        let project = self.project();
        NAME.validate(name)?;
        let definition = definition.into_inner();
        let mutation = Mutation::Put {
            name: name.to_owned(),
            expected,
            definition: Box::new(definition.clone()),
        };
        let tx = self.connection.write()?;
        if let Some(result) = previous(&tx, self.scope, request, &mutation)? {
            return Ok(result);
        }

        if let Definition::Policy(policy) = &definition {
            validate_brokers(&tx, Scope::Project(project), policy)?;
        }

        if let Definition::Broker(route) = &definition
            && !records::exists(
                &tx,
                SECRET_REVISION_EXISTS,
                params![
                    route.secret.id.to_string(),
                    records::signed(route.secret.revision.get())?,
                    project
                ],
            )?
        {
            return Err(StoreError::conflict("broker secret revision unavailable"));
        }

        let reference = next_reference(current(&tx, project, name)?, expected, &definition)?;
        let entry = Entry {
            name: name.to_owned(),
            reference,
            definition,
        };
        let stored = records::signed(reference.revision.get())?;
        tx.prepare_cached(PUT_CATALOG)?.execute(params![
            reference.id.to_string(),
            name,
            stored,
            project
        ])?;
        tx.prepare_cached(INSERT_REVISION)?.execute(params![
            reference.id.to_string(),
            stored,
            records::encode(&entry)?
        ])?;
        let receipt = Receipt {
            mutation,
            result: entry.clone(),
        };
        receipts::insert(&tx, self.scope, RequestKind::Egress, request, &receipt)?;
        tx.commit()?;
        Ok(entry)
    }

    pub fn find_egress_revision(&self, reference: PolicyReference) -> Result<Entry> {
        named(&self.connection, self.scope, reference)
    }

    pub fn get_named_egress(&self, name: &str) -> Result<Option<Entry>> {
        current(&self.connection, self.project(), name)
    }

    pub fn remove_egress(
        &mut self,
        request: RequestId,
        reference: PolicyReference,
    ) -> Result<Entry> {
        let mutation = Mutation::Remove { reference };
        let tx = self.connection.write()?;
        if let Some(result) = previous(&tx, self.scope, request, &mutation)? {
            return Ok(result);
        }

        let entry = named(&tx, self.scope, reference)?;
        let changed = tx.prepare_cached(RELEASE_NAME)?.execute(params![
            reference.id.to_string(),
            records::signed(reference.revision.get())?
        ])?;
        if changed != 1 {
            return Err(StoreError::conflict(
                "network revision is not current or name is already removed",
            ));
        }

        let receipt = Receipt {
            mutation,
            result: entry.clone(),
        };
        receipts::insert(&tx, self.scope, RequestKind::Egress, request, &receipt)?;
        tx.commit()?;
        Ok(entry)
    }
}

#[cfg(test)]
mod tests;
