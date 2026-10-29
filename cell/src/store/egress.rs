//! Immutable network catalogue mutations in the controller authority journal.

use std::num::NonZeroU64;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ControllerStore, StoreError};
use crate::domain::RequestId;
use crate::egress::access::{Definition, Entry, Reference};

mod grants;
#[cfg(test)]
mod tests;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS egress_catalog (
            id TEXT PRIMARY KEY, name TEXT UNIQUE, revision INTEGER NOT NULL CHECK(revision>0)
         );
         CREATE TABLE IF NOT EXISTS egress_revisions (
            id TEXT NOT NULL REFERENCES egress_catalog(id), revision INTEGER NOT NULL CHECK(revision>0),
            record TEXT NOT NULL, PRIMARY KEY(id,revision)
         );
         CREATE TABLE IF NOT EXISTS egress_requests (
            request TEXT PRIMARY KEY, record TEXT NOT NULL
         );",
    )?;
    grants::initialize(connection)
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", deny_unknown_fields)]
enum Mutation {
    Put {
        name: String,
        expected: Option<Reference>,
        definition: Box<Definition>,
    },
    Remove {
        reference: Reference,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    mutation: Mutation,
    result: Entry,
}

fn conflict(message: &str) -> StoreError {
    StoreError::Conflict(message.to_owned())
}

fn revision(reference: Reference) -> Result<i64, StoreError> {
    if reference.id.is_nil() {
        return Err(conflict("invalid network catalogue identity"));
    }
    i64::try_from(reference.revision.get())
        .map_err(|_| conflict("invalid network catalogue revision"))
}

fn resolve(connection: &Connection, reference: Reference) -> Result<Entry, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM egress_revisions WHERE id=?1 AND revision=?2",
            params![reference.id.to_string(), revision(reference)?],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| conflict("network catalogue revision unavailable"))?;
    let entry: Entry = serde_json::from_str(&record)?;
    entry.definition.validate()?;
    if entry.reference != reference {
        return Err(conflict("network catalogue revision identity mismatch"));
    }
    Ok(entry)
}

pub(super) fn validate_selection(
    connection: &Connection,
    selection: crate::egress::EgressPolicy,
) -> Result<(), StoreError> {
    if let crate::egress::EgressPolicy::Restricted(reference) = selection {
        let Definition::Policy(policy) = resolve(connection, reference)?.definition else {
            return Err(conflict(
                "restricted egress requires a policy revision, not a broker route",
            ));
        };
        validate_brokers(connection, &policy)?;
    }
    Ok(())
}

fn validate_brokers(
    connection: &Connection,
    policy: &crate::egress::access::Policy,
) -> Result<(), StoreError> {
    for reference in policy.brokers.values() {
        if !matches!(
            resolve(connection, *reference)?.definition,
            Definition::Broker(_)
        ) {
            return Err(conflict(
                "restricted broker selection must reference a broker route",
            ));
        }
    }
    Ok(())
}

fn current(connection: &Connection, name: &str) -> Result<Option<Entry>, StoreError> {
    let record: Option<String> = connection
        .query_row(
            "SELECT r.record FROM egress_catalog c JOIN egress_revisions r
         ON c.id=r.id AND c.revision=r.revision WHERE c.name=?1",
            [name],
            |row| row.get(0),
        )
        .optional()?;
    record
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn replay(
    connection: &Connection,
    request: RequestId,
    mutation: &Mutation,
) -> Result<Option<Entry>, StoreError> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM egress_requests WHERE request=?1",
            [request.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(record) = record else {
        return Ok(None);
    };
    let receipt: Receipt = serde_json::from_str(&record)?;
    if receipt.mutation != *mutation {
        return Err(conflict("network request ID was used with different input"));
    }
    Ok(Some(receipt.result))
}

fn record_receipt(
    connection: &Connection,
    request: RequestId,
    mutation: Mutation,
    result: &Entry,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO egress_requests VALUES(?1,?2)",
        params![
            request.to_string(),
            serde_json::to_string(&Receipt {
                mutation,
                result: result.clone()
            })?
        ],
    )?;
    Ok(())
}

impl ControllerStore {
    /// Read at most 64 current entries ordered by name, after an optional cursor.
    pub fn egress_entries(&self, after: Option<&str>) -> Result<Vec<Entry>, StoreError> {
        let mut query = self.connection.prepare(
            "SELECT r.record FROM egress_catalog c JOIN egress_revisions r
             ON c.id=r.id AND c.revision=r.revision
             WHERE c.name IS NOT NULL AND (?1 IS NULL OR c.name>?1)
             ORDER BY c.name LIMIT 64",
        )?;
        query
            .query_map([after], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }

    /// Publish a policy or broker revision with compare-and-set and replay receipts.
    /// Names are independent of immutable identities; updates never retarget pins.
    pub fn put_egress(
        &mut self,
        request: RequestId,
        name: &str,
        expected: Option<Reference>,
        definition: Definition,
    ) -> Result<Entry, StoreError> {
        crate::egress::access::validate_name(name)?;
        definition.validate()?;
        let mutation = Mutation::Put {
            name: name.to_owned(),
            expected,
            definition: Box::new(definition.clone()),
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(result) = replay(&tx, request, &mutation)? {
            return Ok(result);
        }
        if let Definition::Policy(policy) = &definition {
            validate_brokers(&tx, policy)?;
        }
        if let Definition::Broker(route) = &definition {
            #[cfg(target_os = "linux")]
            {
                let exists: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM managed_secret_revisions WHERE secret=?1 AND revision=?2)",
                    params![route.secret.id.to_string(), i64::try_from(route.secret.revision.get()).map_err(|_| conflict("invalid broker secret revision"))?],
                    |row| row.get(0),
                )?;
                if !exists {
                    return Err(conflict("broker secret revision unavailable"));
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = route;
                return Err(conflict("managed broker credentials require Linux"));
            }
        }
        let reference = match (current(&tx, name)?, expected) {
            (None, None) => Reference {
                id: Uuid::new_v4(),
                revision: NonZeroU64::MIN,
            },
            (Some(entry), Some(expected)) if entry.reference == expected => {
                if std::mem::discriminant(&entry.definition) != std::mem::discriminant(&definition)
                {
                    return Err(conflict(
                        "network catalogue kind cannot change across revisions",
                    ));
                }
                let next = revision(expected)?
                    .checked_add(1)
                    .ok_or_else(|| conflict("network revision limit reached"))?;
                Reference {
                    id: expected.id,
                    revision: NonZeroU64::new(next as u64)
                        .ok_or_else(|| conflict("invalid network revision"))?,
                }
            }
            _ => return Err(conflict("network revision precondition does not match")),
        };
        let entry = Entry {
            name: name.to_owned(),
            reference,
            definition,
        };
        tx.execute(
            "INSERT INTO egress_catalog VALUES(?1,?2,?3)
                    ON CONFLICT(id) DO UPDATE SET revision=excluded.revision",
            params![reference.id.to_string(), name, revision(reference)?],
        )?;
        tx.execute(
            "INSERT INTO egress_revisions VALUES(?1,?2,?3)",
            params![
                reference.id.to_string(),
                revision(reference)?,
                serde_json::to_string(&entry)?
            ],
        )?;
        record_receipt(&tx, request, mutation, &entry)?;
        tx.commit()?;
        Ok(entry)
    }

    /// Resolve a pinned revision, including after its operator name was removed.
    pub fn egress_revision(&self, reference: Reference) -> Result<Entry, StoreError> {
        resolve(&self.connection, reference)
    }

    /// Resolve the current revision of an active name for a new selection.
    pub fn egress_named(&self, name: &str) -> Result<Option<Entry>, StoreError> {
        current(&self.connection, name)
    }

    /// Remove the current name while retaining pinned revisions and replay history.
    /// This does not revoke execution grants; emergency revocation is separate.
    pub fn remove_egress(
        &mut self,
        request: RequestId,
        reference: Reference,
    ) -> Result<Entry, StoreError> {
        let mutation = Mutation::Remove { reference };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(result) = replay(&tx, request, &mutation)? {
            return Ok(result);
        }
        let entry = resolve(&tx, reference)?;
        let changed = tx.execute(
            "UPDATE egress_catalog SET name=NULL WHERE id=?1 AND revision=?2 AND name IS NOT NULL",
            params![reference.id.to_string(), revision(reference)?],
        )?;
        if changed != 1 {
            return Err(conflict(
                "network revision is not current or name is already removed",
            ));
        }
        record_receipt(&tx, request, mutation, &entry)?;
        tx.commit()?;
        Ok(entry)
    }
}
