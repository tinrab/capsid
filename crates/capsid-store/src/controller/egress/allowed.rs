// The policies of sandboxes that name hosts and secrets instead of a policy.
// One has no name, and its ID comes from its content, so equal sandboxes of a
// project share it. The reaper takes it once nothing uses it.

use std::{
    collections::{BTreeMap, btree_map::Entry as Variable},
    num::NonZeroU64,
};

use capsid_core::uuid::Builder;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_egress::access::{Entry, Policy};
use capsid_model::{
    Egress, EgressId, EgressPolicy, Instance, Name, PolicyReference, ProjectId, Valid,
    Validate as _, change::EgressChange, egress::Allowed,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        egress::{INSERT_REVISION, PUT_CATALOG, current, followed, secrets_of},
    },
    scope::Scope,
};

const POLICY_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM egress_catalog WHERE id = ?1)";

// A program that wants a login before it starts takes any text, and the
// gateway replaces what the program then sends.
const PLACEHOLDER: &str = "added-by-capsid-outside-the-sandbox";

const ID_BYTES: usize = 16;

pub(crate) fn entry(connection: &Connection, project: ProjectId, policy: Policy) -> Result<Entry> {
    let policy = Valid::create(policy)?.into_inner();
    let secrets = secrets_of(connection, project, &policy)?;
    let content = records::encode(&(project, &policy, &secrets))?;
    let digest = ContentDigest::of(content.as_bytes()).to_bytes();
    let mut id = [0; ID_BYTES];
    id.copy_from_slice(&digest[..ID_BYTES]);
    Ok(Entry {
        name: None,
        reference: PolicyReference {
            id: EgressId::from_uuid(Builder::from_custom_bytes(id).into_uuid()),
            revision: NonZeroU64::MIN,
        },
        policy,
        secrets,
    })
}

// Stores what `entry` made, unless an equal sandbox did already.
fn store(connection: &Connection, project: ProjectId, entry: &Entry) -> Result<()> {
    let PolicyReference { id, revision } = entry.reference;
    if records::exists(connection, POLICY_EXISTS, [id])? {
        return Ok(());
    }

    records::execute(
        connection,
        PUT_CATALOG,
        params![id, project, entry.name, revision],
    )?;
    records::execute(
        connection,
        INSERT_REVISION,
        params![id, revision, records::encode(entry)?],
    )?;
    Ok(())
}

fn named(connection: &Connection, project: ProjectId, name: &Name) -> Result<Entry> {
    current(connection, project, name.as_str())?
        .ok_or_else(|| StoreError::missing(Resource::EgressPolicy, name.as_str()))
}

fn selection(connection: &Connection, project: ProjectId, policy: Policy) -> Result<EgressPolicy> {
    if policy == Policy::closed() {
        return Ok(EgressPolicy::Closed);
    }

    if policy == Policy::public() {
        return Ok(EgressPolicy::Public);
    }

    let entry = entry(connection, project, policy)?;
    store(connection, project, &entry)?;
    Ok(EgressPolicy::Follows(entry.in_use()))
}

// What the instance may reach after `change`.
pub(crate) fn changed(
    connection: &Connection,
    instance: &Instance,
    change: &EgressChange,
) -> Result<EgressPolicy> {
    let old = instance.spec.egress;
    if old == EgressPolicy::None {
        return Err(StoreError::invalid(
            "the sandbox has no network card, and none can be added; start one with `--egress closed` to open its network later",
        ));
    }

    let project = instance.project;
    match change {
        EgressChange::Set(Egress::None) => Err(StoreError::invalid(
            "a sandbox keeps its network card; `closed` lets it reach nothing",
        )),
        EgressChange::Set(Egress::Policy(name)) => Ok(EgressPolicy::Follows(
            named(connection, project, name)?.in_use(),
        )),
        EgressChange::Set(Egress::Allow(allowed)) => {
            check_placeholders(allowed.variables(), instance)?;
            selection(connection, project, Policy::from(allowed))
        }
        EgressChange::Set(egress) => Ok(egress.policy()?),
        EgressChange::Edit(edit) => {
            check_placeholders(edit.variables(), instance)?;
            let mut policy = match old {
                EgressPolicy::Follows(selected) => {
                    let entry = followed(connection, Scope::Project(project), selected.id)?;
                    if let Some(name) = entry.name {
                        return Err(StoreError::invalid(format!(
                            "the sandbox follows the egress policy {name}; change that with `capsid egress put`, or give the sandbox hosts of its own with `--egress closed` first"
                        )));
                    }

                    entry.policy
                }
                EgressPolicy::Public => Policy::public(),
                EgressPolicy::None | EgressPolicy::Closed => Policy::closed(),
            };
            policy.edit(edit)?;
            selection(connection, project, policy)
        }
    }
}

// Nothing changes the environment of programs that run already.
fn check_placeholders<'a>(
    variables: impl Iterator<Item = &'a str>,
    instance: &Instance,
) -> Result<()> {
    for variable in variables {
        if instance.spec.environment.get(variable).map(String::as_str) != Some(PLACEHOLDER) {
            return Err(StoreError::invalid(format!(
                "a sandbox that was started already can't get the variable {variable}; name the secret without it"
            )));
        }
    }
    Ok(())
}

fn add_placeholders(
    allowed: &Allowed,
    environment: Option<&mut BTreeMap<String, String>>,
) -> Result<()> {
    let mut variables = allowed.variables().peekable();
    if variables.peek().is_none() {
        return Ok(());
    }

    let environment = environment.ok_or_else(|| {
        StoreError::invalid("there is no environment for the variable of a secret at a host")
    })?;
    for variable in variables {
        match environment.entry(variable.to_owned()) {
            Variable::Occupied(set) if set.get() != PLACEHOLDER => {
                return Err(StoreError::invalid(format!(
                    "{variable} is set, and named by a secret at a host too"
                )));
            }
            Variable::Occupied(_) => {}
            Variable::Vacant(vacant) => {
                vacant.insert(PLACEHOLDER.to_owned());
            }
        }
    }
    Ok(())
}

impl ControllerStore {
    // Puts the ID of the policy in place of its name, or of what a launch
    // allows itself, which gets its placeholders in `environment`.
    pub fn resolve_egress(
        &mut self,
        egress: &mut Egress,
        environment: Option<&mut BTreeMap<String, String>>,
    ) -> Result<()> {
        egress.validate()?;
        let project = self.project();
        let entry = match egress {
            Egress::None | Egress::Closed | Egress::Public | Egress::Follows(_) => return Ok(()),
            Egress::Policy(name) => named(&self.connection, project, name)?,
            Egress::Allow(allowed) => {
                add_placeholders(allowed, environment)?;
                let entry = entry(&self.connection, project, Policy::from(&*allowed))?;
                if !records::exists(&self.connection, POLICY_EXISTS, [entry.id()])? {
                    let tx = self.connection.write()?;
                    store(&tx, project, &entry)?;
                    tx.commit()?;
                }
                entry
            }
        };
        *egress = Egress::Follows(entry.in_use());
        Ok(())
    }
}
