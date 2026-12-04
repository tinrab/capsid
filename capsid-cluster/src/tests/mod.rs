mod credential_recovery;
mod direct_attachments;
mod initialization;
mod membership;
mod p2p;
mod ingress;
mod peers;
mod proxy;
mod proxy_routes;
mod relay;
mod sessions;
mod tokens;

use capsid_identity::Credentials;

use capsid_host::StateLayout;
use capsid_model::{ClusterId, Category, RequestId, cluster::Role, versions};
use capsid_protocol::encoding;
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;

use super::*;
use capsid_cluster_registry::Registry;
use crate::testing::{bootstrap, enrollment};

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;
use capsid_host::testing::free_address;
use capsid_cluster_protocol::{Grant, Route};

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}
