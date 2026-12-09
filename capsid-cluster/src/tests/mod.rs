mod credential_recovery;
mod direct_attachments;
mod ingress;
mod initialization;
mod membership;
mod p2p;
mod peers;
mod private_routes;
mod proxy;
mod proxy_routes;
mod relay;
mod sessions;
mod tokens;

use std::fs;

use capsid_authority::Authority;
use capsid_cluster_protocol::{Grant, Route};
use capsid_cluster_registry::{self as registry, Registry};
use capsid_core::{Category, encoding, testing::Result};
use capsid_host::{StateLayout, testing::free_address};
use capsid_identity::{ControlTransport, Credentials, private_read};
use capsid_model::{
    ClusterId, NodeId, RequestId,
    cluster::{Endpoint, Role},
    versions,
};
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;

use super::*;
use crate::{
    bootstrap::initialize,
    testing::{bootstrap, enrollment},
};

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}
