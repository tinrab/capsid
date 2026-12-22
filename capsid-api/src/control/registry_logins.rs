use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    RegistryReference, Valid,
    api::{RegistryLogin, RegistryLogout},
};

fn normalize(registry: &str) -> Result<String> {
    let invalid = || Error::invalid("invalid registry host");
    if registry.is_empty() || registry.contains(['/', '@']) {
        return Err(invalid());
    }

    let reference: RegistryReference = format!("{registry}/capsid/login:latest")
        .parse()
        .map_err(|_| invalid())?;
    Ok(reference.registry().to_owned())
}

pub(crate) struct Put {
    pub login: RegistryLogin,
}

impl Request for Put {
    type Reply = RegistryLogin;

    fn run(self, context: Context<'_>) -> Result<RegistryLogin> {
        let mut login = self.login;
        login.registry = normalize(&login.registry)?;
        let login = Valid::create(login)?;
        context.store.put_registry_login(&login)?;
        Ok(login.into_inner())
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
    pub registry: String,
}

impl Request for Remove {
    type Reply = RegistryLogout;

    fn run(self, context: Context<'_>) -> Result<RegistryLogout> {
        Ok(RegistryLogout {
            removed: context
                .store
                .remove_registry_login(&normalize(&self.registry)?)?,
        })
    }
}
