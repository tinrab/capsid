// The policies of launches that name hosts and secrets instead of a policy.
// One has no name, and its ID comes from its content, so equal launches of a
// project share it. The reaper takes it once nothing uses it.

use std::{
    collections::{BTreeMap, btree_map::Entry as Variable},
    num::NonZeroU64,
};

use capsid_core::uuid::Builder;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_egress::access::{Entry, Policy};
use capsid_model::{
    Egress, EgressId, PolicyReference, ProjectId, Valid, Validate as _, egress::Allowed,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    egress::{INSERT_REVISION, PUT_CATALOG, current, secrets_of},
};

const POLICY_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM egress_catalog WHERE id = ?1)";

// A program that wants a login before it starts takes any text, and the
// gateway replaces what the program then sends.
const PLACEHOLDER: &str = "added-by-capsid-outside-the-sandbox";

const ID_BYTES: usize = 16;

pub(crate) fn entry(
    connection: &Connection,
    project: ProjectId,
    allowed: &Allowed,
) -> Result<Entry> {
    let policy = Valid::create(Policy::from(allowed))?.into_inner();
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

// Stores what `entry` made, unless an equal launch did already.
pub(crate) fn store(connection: &Connection, project: ProjectId, entry: &Entry) -> Result<()> {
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
            Egress::Policy(name) => current(&self.connection, project, name.as_str())?
                .ok_or_else(|| StoreError::missing(Resource::EgressPolicy, name.as_str()))?,
            Egress::Allow(allowed) => {
                add_placeholders(allowed, environment)?;
                let entry = entry(&self.connection, project, allowed)?;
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
