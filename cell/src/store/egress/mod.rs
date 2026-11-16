mod grants;

use std::{mem, num::NonZeroU64};

use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records,
};
use crate::{
    domain::{EgressPolicy, NAME, PolicyReference, RequestId},
    egress::access::{Definition, Entry, Policy},
};

const CURRENT: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name = ?1";

const ENTRIES: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name IS NOT NULL AND (?1 IS NULL OR c.name > ?1)
    ORDER BY c.name
    LIMIT 64";

const SECRET_REVISION_EXISTS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM managed_secret_revisions WHERE secret = ?1 AND revision = ?2
    )";

const PUT_CATALOG: &str = "
    INSERT INTO egress_catalog VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET revision = excluded.revision";

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS egress_catalog (
            id TEXT PRIMARY KEY, name TEXT UNIQUE, revision INTEGER NOT NULL CHECK(revision>0)
         );
         CREATE TABLE IF NOT EXISTS egress_revisions (
            id TEXT NOT NULL REFERENCES egress_catalog(id), revision INTEGER NOT NULL CHECK(revision>0),
            record TEXT NOT NULL, PRIMARY KEY(id,revision)
         );",
    )?;
    grants::initialize(connection)
}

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
        return Err(StoreError::Conflict(
            "invalid network catalogue identity".into(),
        ));
    }
    i64::try_from(reference.revision.get())
        .map_err(|_| StoreError::Conflict("invalid network catalogue revision".into()))
}

fn resolve(connection: &Connection, reference: PolicyReference) -> Result<Entry, StoreError> {
    let entry: Entry = records::get(
        connection,
        "SELECT record FROM egress_revisions WHERE id = ?1 AND revision = ?2",
        params![reference.id.to_string(), revision(reference)?],
    )?
    .ok_or_else(|| StoreError::Conflict("network catalogue revision unavailable".into()))?;
    entry.definition.validate()?;
    if entry.reference != reference {
        return Err(StoreError::Conflict(
            "network catalogue revision identity mismatch".into(),
        ));
    }
    Ok(entry)
}

pub(crate) fn validate_selection(
    connection: &Connection,
    selection: EgressPolicy,
) -> Result<(), StoreError> {
    if let Some(reference) = selection.policy() {
        let Definition::Policy(policy) = resolve(connection, reference)?.definition else {
            return Err(StoreError::Conflict(
                "restricted and brokered egress require a policy revision, not a broker route"
                    .into(),
            ));
        };
        validate_brokers(connection, &policy)?;
    }
    Ok(())
}

fn validate_brokers(connection: &Connection, policy: &Policy) -> Result<(), StoreError> {
    for reference in policy.brokers.values() {
        if !matches!(
            resolve(connection, *reference)?.definition,
            Definition::Broker(_)
        ) {
            return Err(StoreError::Conflict(
                "restricted broker selection must reference a broker route".into(),
            ));
        }
    }
    Ok(())
}

fn current(connection: &Connection, name: &str) -> Result<Option<Entry>, StoreError> {
    records::get(connection, CURRENT, [name])
}

fn previous(
    connection: &Connection,
    request: RequestId,
    mutation: &Mutation,
) -> Result<Option<Entry>, StoreError> {
    let Some(receipt) = receipts::get::<Receipt>(connection, RequestKind::Egress, request)? else {
        return Ok(None);
    };
    if receipt.mutation != *mutation {
        return Err(StoreError::Conflict(
            "network request ID was used with different input".into(),
        ));
    }
    Ok(Some(receipt.result))
}

impl ControllerStore {
    pub fn egress_entries(&self, after: Option<&str>) -> Result<Vec<Entry>, StoreError> {
        records::list(&self.connection, ENTRIES, [after])
    }

    pub fn put_egress(
        &mut self,
        request: RequestId,
        name: &str,
        expected: Option<PolicyReference>,
        definition: Definition,
    ) -> Result<Entry, StoreError> {
        NAME.validate(name)?;
        definition.validate()?;
        let mutation = Mutation::Put {
            name: name.to_owned(),
            expected,
            definition: Box::new(definition.clone()),
        };
        let tx = self.connection.write()?;
        if let Some(result) = previous(&tx, request, &mutation)? {
            return Ok(result);
        }

        if let Definition::Policy(policy) = &definition {
            validate_brokers(&tx, policy)?;
        }

        if let Definition::Broker(route) = &definition {
            let secret_revision = i64::try_from(route.secret.revision.get())
                .map_err(|_| StoreError::Conflict("invalid broker secret revision".into()))?;
            if !records::exists(
                &tx,
                SECRET_REVISION_EXISTS,
                params![route.secret.id.to_string(), secret_revision],
            )? {
                return Err(StoreError::Conflict(
                    "broker secret revision unavailable".into(),
                ));
            }
        }

        let reference = match (current(&tx, name)?, expected) {
            (None, None) => PolicyReference {
                id: Uuid::new_v4(),
                revision: NonZeroU64::MIN,
            },
            (Some(entry), Some(expected)) if entry.reference == expected => {
                if mem::discriminant(&entry.definition) != mem::discriminant(&definition) {
                    return Err(StoreError::Conflict(
                        "network catalogue kind cannot change across revisions".into(),
                    ));
                }

                let next = revision(expected)?
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Conflict("network revision limit reached".into()))?;
                PolicyReference {
                    id: expected.id,
                    revision: NonZeroU64::new(next as u64)
                        .ok_or_else(|| StoreError::Conflict("invalid network revision".into()))?,
                }
            }
            _ => {
                return Err(StoreError::Conflict(
                    "network revision precondition does not match".into(),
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
            params![reference.id.to_string(), name, revision(reference)?],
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
        receipts::insert(&tx, RequestKind::Egress, request, &receipt)?;
        tx.commit()?;
        Ok(entry)
    }

    pub fn egress_revision(&self, reference: PolicyReference) -> Result<Entry, StoreError> {
        resolve(&self.connection, reference)
    }

    pub fn egress_named(&self, name: &str) -> Result<Option<Entry>, StoreError> {
        current(&self.connection, name)
    }

    pub fn remove_egress(
        &mut self,
        request: RequestId,
        reference: PolicyReference,
    ) -> Result<Entry, StoreError> {
        let mutation = Mutation::Remove { reference };
        let tx = self.connection.write()?;
        if let Some(result) = previous(&tx, request, &mutation)? {
            return Ok(result);
        }

        let entry = resolve(&tx, reference)?;
        let changed = tx.execute(
            "UPDATE egress_catalog SET name = NULL WHERE id = ?1 AND revision = ?2 AND name IS NOT NULL",
            params![reference.id.to_string(), revision(reference)?],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict(
                "network revision is not current or name is already removed".into(),
            ));
        }

        let receipt = Receipt {
            mutation,
            result: entry.clone(),
        };
        receipts::insert(&tx, RequestKind::Egress, request, &receipt)?;
        tx.commit()?;
        Ok(entry)
    }
}

#[cfg(test)]
mod tests;
