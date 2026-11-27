mod initialization;
mod membership;
mod tokens;

use cell_identity::Credentials;

use cell_host::StateLayout;
use cell_model::{Category, versions};
use cell_protocol::encoding;
use cell_store::{ControllerStore, WorkerJournal};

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
