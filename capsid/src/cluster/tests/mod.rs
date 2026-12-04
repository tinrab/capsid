mod initialization;
mod membership;
mod tokens;

use capsid_identity::Credentials;

use capsid_host::StateLayout;
use capsid_model::{Category, versions};
use capsid_protocol::encoding;
use capsid_store::{ControllerStore, WorkerJournal};

use super::*;
use crate::{
    cluster::{
        registry::Registry,
        testing::{bootstrap, enrollment},
        transport::Route,
    },
    testing::{Result, free_address},
};

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}
