mod initialization;
mod membership;
mod sessions;
mod tokens;

use capsid_identity::Credentials;

use capsid_host::StateLayout;
use capsid_model::{Category, versions};
use capsid_protocol::encoding;
use capsid_store::{ControllerStore, WorkerJournal};

use super::*;
use crate::{cluster::{registry::Registry, testing::{bootstrap, enrollment}}, testing::{Result, free_address}};
use capsid_cluster_protocol::Route;

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}
