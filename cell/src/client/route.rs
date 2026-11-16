use std::fmt::Display;

use cell_registry::RegistryReference;

use crate::{
    domain::{IMAGE_ALIAS, LedgerId, NAME, PolicyReference, SECRET_NAME, SELECTOR},
    error::{Error, Result},
};

pub const HEALTH: &str = "/v1/health";

pub const NODE: &str = "/v1/node";

pub const INSTANCES: &str = "/v1/instances";

pub const RUNS: &str = "/v1/runs";

pub const OPERATIONS: &str = "/v1/operations";

pub const VOLUMES: &str = "/v1/volumes";

pub const NETWORKS: &str = "/v1/networks";

pub const IMAGE_CATALOG: &str = "/v1/image-catalog";

pub const IMAGE_PULLS: &str = "/v1/image-pulls";

pub const IMAGE_IMPORTS: &str = "/v1/image-imports";

pub const IMAGE_PREPARATIONS: &str = "/v1/image-preparations";

pub const CACHE: &str = "/v1/cache";

pub const CACHE_PRUNES: &str = "/v1/cache/prunes";

pub const CHECKPOINTS: &str = "/v1/checkpoints";

pub const TEMPLATES: &str = "/v1/templates";

pub const POOLS: &str = "/v1/pools";

pub const POOL_CLAIMS: &str = "/v1/pool-claims";

pub const WORKLOADS: &str = "/v1/workloads";

pub const JOB_GROUPS: &str = "/v1/job-groups";

pub const WORKSPACES: &str = "/v1/workspaces";

pub const WORKSPACE_ATTACHMENTS: &str = "/v1/workspace-attachments";

pub const SECRETS: &str = "/v1/secrets";

pub const REGISTRY_LOGINS: &str = "/v1/registry-logins";

pub const REGISTRY_LOGOUT: &str = "/v1/registry-logins/remove";

pub const LEDGERS: &str = "/v1/ledgers";

pub const EGRESS: &str = "/v1/egress";

pub const EGRESS_REMOVE: &str = "/v1/egress/remove";

pub const EGRESS_GRANTS: &str = "/v1/egress/grants";

pub const CLUSTER: &str = "/v1/cluster";

pub const CLUSTER_CONTROLLERS: &str = "/v1/cluster/controllers";

pub const CLUSTER_NETWORKING: &str = "/v1/cluster/networking";

pub const CLUSTER_PEERS: &str = "/v1/cluster/peers";

pub const CLUSTER_PEER_REPLACE: &str = "/v1/cluster/peers/replace";

pub const CLUSTER_RELAYS: &str = "/v1/cluster/relays";

pub const CLUSTER_NODES: &str = "/v1/cluster/nodes";

pub const CLUSTER_TOKENS: &str = "/v1/cluster/tokens";

pub const CLUSTER_RECOVER: &str = "/v1/cluster/recover";

pub fn item(collection: &str, id: impl Display) -> String {
    format!("{collection}/{id}")
}

pub fn select(collection: &str, selector: &str) -> Result<String> {
    SELECTOR.validate(selector)?;
    Ok(item(collection, selector))
}

pub fn image(name: &str) -> Result<String> {
    if IMAGE_ALIAS.validate(name).is_ok() {
        return Ok(item(IMAGE_CATALOG, name));
    }

    let reference = name
        .parse::<RegistryReference>()
        .map_err(|error| Error::invalid("invalid image name or reference").with_source(error))?;
    Ok(item(IMAGE_CATALOG, reference))
}

pub fn ledger(target: &str) -> Result<String> {
    if target.parse::<LedgerId>().is_err() {
        NAME.validate(target)?;
    }
    Ok(item(LEDGERS, target))
}

pub fn secret(name: &str) -> Result<String> {
    SECRET_NAME.validate(name)?;
    Ok(item(SECRETS, name))
}

// An egress entry selected by name, or by `ID:REVISION` for one revision.
pub fn egress_policy(selector: &str) -> Result<String> {
    if selector.contains(':') {
        let reference: PolicyReference = selector.parse()?;
        return Ok(format!(
            "{EGRESS}/revisions/{}/{}",
            reference.id, reference.revision
        ));
    }

    NAME.validate(selector)?;
    Ok(format!("{EGRESS}/names/{selector}"))
}
