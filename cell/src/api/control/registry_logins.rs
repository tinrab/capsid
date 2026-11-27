use cell_model::api::{RegistryLogin, RegistryLogout};

use super::{Owners, Request};
use crate::error::Result;

pub(crate) struct Put {
    pub(crate) login: RegistryLogin,
}

impl Request for Put {
    type Reply = RegistryLogin;

    fn run(self, owners: Owners<'_>) -> Result<RegistryLogin> {
        owners.store.put_registry_login(&self.login)?;
        Ok(self.login)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<RegistryLogin>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<RegistryLogin>> {
        Ok(owners.store.list_registry_logins()?)
    }
}

pub(crate) struct Remove {
    pub(crate) registry: String,
}

impl Request for Remove {
    type Reply = RegistryLogout;

    fn run(self, owners: Owners<'_>) -> Result<RegistryLogout> {
        Ok(RegistryLogout {
            removed: owners.store.remove_registry_login(&self.registry)?,
        })
    }
}
