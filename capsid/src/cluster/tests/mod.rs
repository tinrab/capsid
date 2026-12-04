mod credential_recovery;
mod direct_attachments;
mod initialization;
mod membership;
mod p2p;
mod peers;
mod sessions;
mod tokens;

use capsid_identity::Credentials;

use capsid_host::StateLayout;
use capsid_model::{Category, versions};
use capsid_protocol::encoding;
use capsid_store::{ControllerStore, WorkerJournal};

use super::*;
use crate::{cluster::{registry::Registry, testing::{bootstrap, enrollment}}, testing::Result};
use capsid_host::testing::free_address;
use capsid_cluster_protocol::Route;

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}
