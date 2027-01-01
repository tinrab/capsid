use capsid_client::Client;
use capsid_model::{Instance, Name, Runtime, ledger::Access};

use crate::{
    api::{Api, running},
    clients::Replica,
    error::{Error, Result},
    http::Address,
    plan::{Plan, Service},
    steps::Kind,
};

// The database, as Capsid runs it.
pub(crate) struct Subject {
    pub(crate) workload: Name,

    // How many replicas it has, whose numbers count from 0.
    pub(crate) replicas: u16,

    pub(crate) follower: Option<Name>,

    pub(crate) ledger: Option<Name>,

    // The replicas claim the ledger's shards, so one of them is a holder. It is
    // known once the database takes writes. Where nobody claims, all replicas
    // append.
    pub(crate) claimed: bool,

    // Every replica is a VM.
    pub(crate) virtual_machines: bool,

    // Where each replica mounts its first volume, if it has one that it writes.
    pub(crate) volume: Option<String>,

    // A replica may start with empty volumes.
    pub(crate) rebuilds: bool,

    // The ledger has another worker to move to.
    pub(crate) movable: bool,

    pub(crate) without: Vec<Kind>,
}

impl Subject {
    // Finds the database and its replicas, in the order of their numbers.
    pub(crate) async fn find(plan: &Plan, client: &Client) -> Result<(Self, Vec<Replica>)> {
        let api = Api(client);
        let Service { workload, port } = &plan.database;
        let inspection = api.workload(workload).await?;
        let wanted = usize::from(inspection.workload.desired_replicas);
        let mut replicas = running(inspection);
        replicas.sort_by_key(|(ordinal, _)| *ordinal);
        let Some((_, first)) = replicas.first() else {
            return Err(Error::invalid(format!("{workload} has no replica to test")));
        };
        // Faults find a replica by its number, and clients by its place here.
        let numbered = (0..)
            .zip(&replicas)
            .all(|(number, (ordinal, _))| number == *ordinal);
        if !numbered || replicas.len() < wanted {
            return Err(Error::busy(format!(
                "{workload} has a replica that starts or is replaced, and a check needs all of them"
            )));
        }

        let ledger = plan.ledger.clone().or_else(|| appended(first));
        let movable = match &ledger {
            Some(ledger) => api
                .shards(ledger)
                .await?
                .iter()
                .any(|status| status.shard.replicas.len() > 1),
            None => false,
        };
        let subject = Self {
            workload: workload.clone(),
            replicas: u16::try_from(replicas.len())
                .map_err(|error| Error::invalid("too many replicas").with_source(error))?,
            follower: plan
                .follower
                .as_ref()
                .map(|follower| follower.workload.clone()),
            ledger,
            claimed: false,
            virtual_machines: replicas
                .iter()
                .all(|(_, instance)| instance.spec.runtime == Runtime::Firecracker),
            volume: first
                .spec
                .mounts
                .iter()
                .find(|mount| !mount.read_only)
                .map(|mount| mount.target.clone()),
            rebuilds: first.spec.rebuild.is_some(),
            movable,
            without: plan.without.clone(),
        };
        let replicas = replicas
            .iter()
            .map(|(ordinal, instance)| Replica {
                name: ordinal.to_string(),
                address: Address::new(client.clone(), instance.id, *port),
            })
            .collect();
        Ok((subject, replicas))
    }
}

// The only ledger that the replica may append to.
fn appended(replica: &Instance) -> Option<Name> {
    let mut appended = replica
        .spec
        .ledgers
        .iter()
        .filter(|binding| binding.access == Access::Append);
    let ledger = appended.next()?;
    appended.next().is_none().then(|| ledger.name.clone())
}
