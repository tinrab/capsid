pub(crate) mod allowed;
mod leases;

use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_database::{
    Resource, Result, StoreError,
    records::{self, Page},
};
use capsid_egress::access::{Entry, Policy, Reach};
use capsid_model::{
    Egress, EgressId, EgressPolicy, NAME, PolicyReference, ProjectId, RequestId, SecretId,
    SecretName, Valid, time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        bindings::{self, Bound},
        secrets,
    },
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const ENTRY_BY_NAME: &str = "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name = ?1 AND c.project = ?2";

const ENTRY_BY_ID: &str = concat!(
    "
    SELECT r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.id = ?1
        AND (",
    in_scope!("c.project", "?2"),
    ")"
);

const PROJECT_BY_ID: &str = "SELECT project FROM egress_catalog WHERE id = ?1";

const PAGE_ENTRIES: &str = concat!(
    "
    SELECT c.id, r.record FROM egress_catalog c
    JOIN egress_revisions r ON c.id = r.id AND c.revision = r.revision
    WHERE c.name IS NOT NULL
        AND (?2 IS NULL OR c.id > ?2)
        AND (",
    in_scope!("c.project", "?1"),
    ")
    ORDER BY c.id"
);

const PUT_CATALOG: &str = "
    INSERT INTO egress_catalog (id, project, name, revision) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET revision = excluded.revision";

const ENTRY_BY_REVISION: &str = concat!(
    "
    SELECT r.record FROM egress_revisions r JOIN egress_catalog c ON c.id = r.id
    WHERE r.id = ?1 AND r.revision = ?2
        AND (",
    in_scope!("c.project", "?3"),
    ")"
);

const INSERT_REVISION: &str =
    "INSERT INTO egress_revisions (id, revision, record) VALUES (?1, ?2, ?3)";

const RELEASE_NAME: &str = "
    UPDATE egress_catalog SET name = NULL
    WHERE id = ?1 AND revision = ?2 AND name IS NOT NULL";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Mutation {
    Put {
        name: String,
        expected: Option<PolicyReference>,
        policy: Box<Policy>,
    },
    Remove {
        reference: PolicyReference,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    mutation: Mutation,

    reference: PolicyReference,
}

fn find_revision(
    connection: &Connection,
    scope: Scope,
    reference: PolicyReference,
) -> Result<Entry> {
    records::get(
        connection,
        ENTRY_BY_REVISION,
        params![reference.id, reference.revision, scope.glob()],
    )?
    .ok_or_else(|| StoreError::missing(Resource::EgressPolicy, reference.to_string()))
}

// The newest revision of a policy that something in `scope` follows.
fn followed(connection: &Connection, scope: Scope, id: EgressId) -> Result<Entry> {
    records::get(connection, ENTRY_BY_ID, params![id, scope.glob()])?
        .ok_or_else(|| StoreError::conflict("the egress policy is unavailable"))
}

pub(crate) fn validate_selection(
    connection: &Connection,
    project: ProjectId,
    selection: EgressPolicy,
) -> Result<()> {
    let EgressPolicy::Follows(selected) = selection else {
        return Ok(());
    };
    if followed(connection, Scope::Project(project), selected.id)?.in_use() != selected {
        return Err(StoreError::conflict(
            "the launch and its egress policy differ in whether everything is reached directly",
        ));
    }
    Ok(())
}

// What a selection stands for now; nothing for one without a network.
pub(crate) fn policy_of(connection: &Connection, selection: EgressPolicy) -> Result<Policy> {
    Ok(match selection {
        EgressPolicy::None | EgressPolicy::Closed => Policy::closed(),
        EgressPolicy::Public => Policy::public(),
        EgressPolicy::Follows(selected) => followed(connection, Scope::All, selected.id)?.policy,
    })
}

// Whether a selection reaches hosts that nobody listed.
pub(crate) fn reaches_any_host(connection: &Connection, selection: EgressPolicy) -> Result<bool> {
    Ok(!matches!(
        policy_of(connection, selection)?.reach,
        Reach::Only(_)
    ))
}

// What a launch of `project` asks for, before anything is stored for it.
pub(crate) fn asked(
    connection: &Connection,
    project: ProjectId,
    egress: &Egress,
) -> Result<Policy> {
    match egress {
        Egress::Allow(asked) => {
            Ok(allowed::entry(connection, project, Policy::from(asked))?.policy)
        }
        Egress::Policy(name) => Ok(current(connection, project, name.as_str())?
            .ok_or_else(|| StoreError::missing(Resource::EgressPolicy, name.as_str()))?
            .policy),
        _ => policy_of(connection, egress.policy()?),
    }
}

// The secrets that a policy of `project` names, which it follows by their IDs.
fn secrets_of(
    connection: &Connection,
    project: ProjectId,
    policy: &Policy,
) -> Result<BTreeMap<SecretName, SecretId>> {
    policy
        .secret_names()
        .map(|name| {
            let secret = secrets::current(connection, project, name)?;
            Ok((name.clone(), secret.id))
        })
        .collect()
}

// The reference a put writes: a new policy for a new name, or the next
// revision of the expected current one, which keeps its kind of reach.
fn next_reference(
    current: Option<Entry>,
    expected: Option<PolicyReference>,
    policy: &Policy,
) -> Result<PolicyReference> {
    match (current, expected) {
        (None, None) => Ok(PolicyReference {
            id: EgressId::new(),
            revision: NonZeroU64::MIN,
        }),
        (Some(entry), Some(expected)) if entry.reference == expected => {
            let (old, new) = (entry.policy.reach.kind(), policy.reach.kind());
            // Projects were checked against the kind when they launched.
            if old != new {
                return Err(StoreError::conflict(format!(
                    "the policy reaches {old} and can't change to {new}, since what uses it was allowed that much; put another policy"
                )));
            }

            let next = records::next_sequence(expected.revision.get(), "egress policy revision")?;
            Ok(PolicyReference {
                id: expected.id,
                revision: NonZeroU64::new(next)
                    .ok_or_else(|| StoreError::corrupt("a stored egress revision is corrupt"))?,
            })
        }
        _ => Err(StoreError::conflict(
            "the egress policy isn't at the expected revision",
        )),
    }
}

fn current(connection: &Connection, project: ProjectId, name: &str) -> Result<Option<Entry>> {
    records::get(connection, ENTRY_BY_NAME, params![name, project])
}

fn replayed(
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
        |old: Receipt| (old.mutation == *mutation).then_some(old.reference),
    )?
    .map(|reference| find_revision(connection, scope, reference))
    .transpose()
}

impl ControllerStore {
    pub fn page_egress(&self, after: Option<&str>) -> Result<Page<Entry>> {
        records::page(
            &self.connection,
            PAGE_ENTRIES,
            params![self.scope.glob(), after],
        )
    }

    pub fn put_egress(
        &mut self,
        request: RequestId,
        name: &str,
        expected: Option<PolicyReference>,
        policy: Valid<Policy>,
        now: UnixMillis,
    ) -> Result<Entry> {
        let project = self.project();
        NAME.validate(name)?;
        let policy = policy.into_inner();
        let mutation = Mutation::Put {
            name: name.to_owned(),
            expected,
            policy: Box::new(policy.clone()),
        };
        let tx = self.connection.write()?;
        if let Some(result) = replayed(&tx, self.scope, request, &mutation)? {
            return Ok(result);
        }

        let reference = next_reference(current(&tx, project, name)?, expected, &policy)?;
        let entry = Entry {
            name: Some(name.to_owned()),
            reference,
            secrets: secrets_of(&tx, project, &policy)?,
            policy,
        };
        records::execute(
            &tx,
            PUT_CATALOG,
            params![reference.id, project, name, reference.revision],
        )?;
        records::execute(
            &tx,
            INSERT_REVISION,
            params![reference.id, reference.revision, records::encode(&entry)?],
        )?;
        let receipt = Receipt {
            mutation,
            reference: entry.reference,
        };
        receipts::insert(&tx, self.scope, RequestKind::Egress, request, &receipt, now)?;
        tx.commit()?;
        Ok(entry)
    }

    pub fn find_egress_revision(&self, reference: PolicyReference) -> Result<Entry> {
        find_revision(&self.connection, self.scope, reference)
    }

    pub fn get_named_egress(&self, name: &str) -> Result<Option<Entry>> {
        current(&self.connection, self.project(), name)
    }

    pub fn remove_egress(
        &mut self,
        request: RequestId,
        reference: PolicyReference,
        now: UnixMillis,
    ) -> Result<Entry> {
        let mutation = Mutation::Remove { reference };
        let tx = self.connection.write()?;
        if let Some(result) = replayed(&tx, self.scope, request, &mutation)? {
            return Ok(result);
        }

        let entry = find_revision(&tx, self.scope, reference)?;
        let project = records::value(&tx, PROJECT_BY_ID, [entry.id()])?
            .ok_or_else(|| StoreError::corrupt("an egress policy has no project"))?;
        bindings::ensure_unused(&tx, project, Bound::Egress(entry.id()))?;
        let changed =
            records::execute(&tx, RELEASE_NAME, params![reference.id, reference.revision])?;
        if changed != 1 {
            return Err(StoreError::conflict(
                "the egress policy isn't at that revision, or was removed",
            ));
        }

        let receipt = Receipt {
            mutation,
            reference: entry.reference,
        };
        receipts::insert(&tx, self.scope, RequestKind::Egress, request, &receipt, now)?;
        tx.commit()?;
        Ok(entry)
    }
}

#[cfg(test)]
mod tests;
