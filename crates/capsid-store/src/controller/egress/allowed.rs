// The policies of launches that name hosts and brokers instead of a policy.
// One has no name, and its ID comes from its content, so equal launches of a
// project share it. The reaper takes it once nothing uses it.

use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_core::uuid::Builder;
use capsid_database::{Result, records};
use capsid_egress::access::{BrokerRoute, Definition, Entry, Policy};
use capsid_model::{
    Egress, EgressId, EgressPolicy, PolicyReference, ProjectId, Valid, Validate as _,
    egress::Allowed,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    egress::{INSERT_REVISION, PUT_CATALOG},
    secrets,
};

const REVISION_EXISTS: &str =
    "SELECT EXISTS(SELECT 1 FROM egress_revisions WHERE id = ?1 AND revision = ?2)";

const ID_BYTES: usize = 16;

fn entry(project: ProjectId, definition: Definition) -> Result<Entry> {
    let definition = Valid::create(definition)?.into_inner();
    let content = records::encode(&(project, &definition))?;
    let digest = ContentDigest::of(content.as_bytes()).to_bytes();
    let mut id = [0; ID_BYTES];
    id.copy_from_slice(&digest[..ID_BYTES]);
    Ok(Entry {
        name: None,
        reference: PolicyReference {
            id: EgressId::from_uuid(Builder::from_custom_bytes(id).into_uuid()),
            revision: NonZeroU64::MIN,
        },
        definition,
    })
}

// The policy for what a launch of the project allows itself, and the routes of
// its brokers with the secrets' current revisions.
fn describe(
    connection: &Connection,
    project: ProjectId,
    allowed: &Allowed,
) -> Result<(Entry, Vec<Entry>)> {
    let mut routes = Vec::new();
    let mut brokers = BTreeMap::new();
    for (name, broker) in &allowed.brokers {
        let secret = secrets::current(connection, project, &broker.secret)?;
        let route = entry(project, Definition::Broker(BrokerRoute::to(broker, secret)))?;
        brokers.insert(name.to_string(), route.reference);
        routes.push(route);
    }

    let policy = Policy::of(&allowed.hosts, brokers);
    Ok((entry(project, Definition::Policy(policy))?, routes))
}

// The policy that `resolve_egress` would put in place of `allowed`, which may
// not exist yet.
pub(crate) fn policy(
    connection: &Connection,
    project: ProjectId,
    allowed: &Allowed,
) -> Result<EgressPolicy> {
    let (policy, _) = describe(connection, project, allowed)?;
    Ok(allowed.under(policy.reference))
}

impl ControllerStore {
    pub fn resolve_egress(&mut self, egress: &mut Egress) -> Result<()> {
        egress.validate()?;
        let Egress::Allow(allowed) = egress else {
            return Ok(());
        };
        let project = self.project();
        let (policy, routes) = describe(&self.connection, project, allowed)?;
        let resolved = allowed.under(policy.reference);
        let mut missing = Vec::new();
        for entry in routes.into_iter().chain([policy]) {
            let PolicyReference { id, revision } = entry.reference;
            if !records::exists(&self.connection, REVISION_EXISTS, params![id, revision])? {
                missing.push(entry);
            }
        }

        if !missing.is_empty() {
            let tx = self.connection.write()?;
            for entry in &missing {
                let PolicyReference { id, revision } = entry.reference;
                records::execute(&tx, PUT_CATALOG, params![id, project, entry.name, revision])?;
                records::execute(
                    &tx,
                    INSERT_REVISION,
                    params![id, revision, records::encode(entry)?],
                )?;
            }

            tx.commit()?;
        }

        *egress = resolved.into();
        Ok(())
    }
}
