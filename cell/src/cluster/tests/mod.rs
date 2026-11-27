mod initialization;
mod issuer;
mod membership;
mod tokens;

use std::sync::Arc;

use cell_model::Category;
use cell_protocol::encoding;
use rcgen::KeyPair;

use super::*;
use crate::{
    cluster::{
        pki::Credentials,
        registry::Registry,
        testing::{bootstrap, enrollment},
        transport::Route,
    },
    host::{self, StateLayout},
    store::{ControllerStore, WorkerJournal},
    testing::{Result, free_address},
    versions,
};

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}
