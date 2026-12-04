use capsid_model::api::{RegistryLogin, RegistryLogout};

use crate::{
    controller::{Context, Request},
    error::Result,
};

pub(crate) struct Put {
    pub(crate) login: RegistryLogin,
}

impl Request for Put {
    type Reply = RegistryLogin;

    fn run(self, context: Context<'_>) -> Result<RegistryLogin> {
        context.store.put_registry_login(&self.login)?;
        Ok(self.login)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<RegistryLogin>;

    fn run(self, context: Context<'_>) -> Result<Vec<RegistryLogin>> {
        Ok(context.store.list_registry_logins()?)
    }
}

pub(crate) struct Remove {
    pub(crate) registry: String,
}

impl Request for Remove {
    type Reply = RegistryLogout;

    fn run(self, context: Context<'_>) -> Result<RegistryLogout> {
        Ok(RegistryLogout {
            removed: context.store.remove_registry_login(&self.registry)?,
        })
    }
}
