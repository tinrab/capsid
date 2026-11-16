use serde_json::Value;

use super::Owners;
use crate::{
    api::{Error, RegistryLoginAction, RegistryLogout, encode},
    error::Result,
};

pub(crate) fn dispatch(action: RegistryLoginAction, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners { store, .. } = owners;
    match action {
        RegistryLoginAction::Put { login } => {
            store.put_registry_login(&login)?;
            encode(login)
        }
        RegistryLoginAction::List => encode(store.list_registry_logins()?),
        RegistryLoginAction::Remove { registry } => encode(RegistryLogout {
            removed: store.remove_registry_login(&registry)?,
        }),
    }
}
