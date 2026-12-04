mod grants;

use std::{mem, num::NonZeroU64};

use capsid_egress::access::{Definition, Entry, Policy};
use capsid_model::{EgressPolicy, NAME, PolicyReference, ProjectId, RequestId, Valid, Validate};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::controller::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records,
};

const CURRENT: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name = ?1 AND c.project = ?2";

const ENTRIES: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name IS NOT NULL AND (?1 IS NULL OR c.name > ?1) AND (?2 IS NULL OR c.project = ?2)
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

fn revision(reference: PolicyReference) -> Result<i64, StoreError> {
    if reference.id.is_nil() {
        return Err(StoreError::conflict("invalid network catalogue identity"));
    }
    i64::try_from(reference.revision.get())
        .map_err(|_| StoreError::conflict("invalid network catalogue revision"))
}

// With a project, a revision another project owns is unavailable.
fn resolve(
    connection: &Connection,
    project: Option<ProjectId>,
    reference: PolicyReference,
) -> Result<Entry, StoreError> {
    let entry: Entry = records::get(
        connection,
        "SELECT r.record FROM egress_revisions r JOIN egress_catalog c ON c.id = r.id
         WHERE r.id = ?1 AND r.revision = ?2 AND (?3 IS NULL OR c.project = ?3)",
        params![reference.id.to_string(), revision(reference)?, project],
    )?
    .ok_or_else(|| StoreError::conflict("network catalogue revision unavailable"))?;
    entry.definition.validate()?;
    if entry.reference != reference {
        return Err(StoreError::conflict(
            "network catalogue revision identity mismatch",
        ));
    }
    Ok(entry)
}

pub(crate) fn validate_selection(
    connection: &Connection,
    project: ProjectId,
    selection: EgressPolicy,
) -> Result<(), StoreError> {
    if let Some(reference) = selection.policy() {
        let Definition::Policy(policy) = resolve(connection, Some(project), reference)?.definition
        else {
            return Err(StoreError::conflict(
                "restricted and brokered egress require a policy revision, not a broker route",
            ));
        };
        validate_brokers(connection, Some(project), &policy)?;
    }
    Ok(())
}

fn validate_brokers(
    connection: &Connection,
    project: Option<ProjectId>,
    policy: &Policy,
) -> Result<(), StoreError> {
    for reference in policy.brokers.values() {
        if !matches!(
            resolve(connection, project, *reference)?.definition,
            Definition::Broker(_)
        ) {
            return Err(StoreError::conflict(
                "restricted broker selection must reference a broker route",
            ));
        }
    }
    Ok(())
}

fn current(
    connection: &Connection,
    project: ProjectId,
    name: &str,
) -> Result<Option<Entry>, StoreError> {
    records::get(connection, CURRENT, params![name, project])
}

fn previous(
    connection: &Connection,
    project: Option<ProjectId>,
    request: RequestId,
    mutation: &Mutation,
) -> Result<Option<Entry>, StoreError> {
    receipts::replay(
        connection,
        project,
        RequestKind::Egress,
        request,
        |old: Receipt| (old.mutation == *mutation).then_some(old.result),
    )
}

impl ControllerStore {
    pub fn list_egress_entries(&self, after: Option<&str>) -> Result<Vec<Entry>, StoreError> {
        records::list(&self.connection, ENTRIES, params![after, self.scope])
    }

    pub fn put_egress(
        &mut self,
        request: RequestId,
        name: &str,
        expected: Option<PolicyReference>,
        definition: Valid<Definition>,
    ) -> Result<Entry, StoreError> {
        NAME.validate(name)?;
        let definition = definition.into_inner();
        let mutation = Mutation::Put {
            name: name.to_owned(),
            expected,
            definition: Box::new(definition.clone()),
        };
        let project = self.scope.unwrap_or(ProjectId::DEFAULT);
        let tx = self.connection.write()?;
        if let Some(result) = previous(&tx, self.scope, request, &mutation)? {
            return Ok(result);
        }

        if let Definition::Policy(policy) = &definition {
            validate_brokers(&tx, Some(project), policy)?;
        }

        if let Definition::Broker(route) = &definition {
            let secret_revision = i64::try_from(route.secret.revision.get())
                .map_err(|_| StoreError::conflict("invalid broker secret revision"))?;
            if !records::exists(
                &tx,
                SECRET_REVISION_EXISTS,
                params![route.secret.id.to_string(), secret_revision, project],
            )? {
                return Err(StoreError::conflict("broker secret revision unavailable"));
            }
        }

        let reference = match (current(&tx, project, name)?, expected) {
            (None, None) => PolicyReference {
                id: Uuid::new_v4(),
                revision: NonZeroU64::MIN,
            },
            (Some(entry), Some(expected)) if entry.reference == expected => {
                if mem::discriminant(&entry.definition) != mem::discriminant(&definition) {
                    return Err(StoreError::conflict(
                        "network catalogue kind cannot change across revisions",
                    ));
                }

                let next = revision(expected)?
                    .checked_add(1)
                    .ok_or_else(|| StoreError::quota_exceeded("network revision limit reached"))?;
                PolicyReference {
                    id: expected.id,
                    revision: NonZeroU64::new(next as u64)
                        .ok_or_else(|| StoreError::conflict("invalid network revision"))?,
                }
            }
            _ => {
                return Err(StoreError::conflict(
                    "network revision precondition does not match",
                ));
            }
        };
        let entry = Entry {
            name: name.to_owned(),
            reference,
            definition,
        };
        tx.execute(
            PUT_CATALOG,
            params![
                reference.id.to_string(),
                name,
                revision(reference)?,
                project
            ],
        )?;
        tx.execute(
            "INSERT INTO egress_revisions VALUES (?1, ?2, ?3)",
            params![
                reference.id.to_string(),
                revision(reference)?,
                records::encode(&entry)?
            ],
        )?;
        let receipt = Receipt {
            mutation,
            result: entry.clone(),
        };
        receipts::insert(&tx, self.scope, RequestKind::Egress, request, &receipt)?;
        tx.commit()?;
        Ok(entry)
    }

    pub fn find_egress_revision(&self, reference: PolicyReference) -> Result<Entry, StoreError> {
        resolve(&self.connection, self.scope, reference)
    }

    pub fn get_named_egress(&self, name: &str) -> Result<Option<Entry>, StoreError> {
        current(&self.connection, self.project(), name)
    }

    pub fn remove_egress(
        &mut self,
        request: RequestId,
        reference: PolicyReference,
    ) -> Result<Entry, StoreError> {
        let mutation = Mutation::Remove { reference };
        let tx = self.connection.write()?;
        if let Some(result) = previous(&tx, self.scope, request, &mutation)? {
            return Ok(result);
        }

        let entry = resolve(&tx, self.scope, reference)?;
        let changed = tx.execute(
            "UPDATE egress_catalog SET name = NULL WHERE id = ?1 AND revision = ?2 AND name IS NOT NULL",
            params![reference.id.to_string(), revision(reference)?],
        )?;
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
