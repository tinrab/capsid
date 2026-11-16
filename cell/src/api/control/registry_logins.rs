use serde_json::{Value, json};

use super::Owners;
use crate::{
    api::{Error, RegistryLoginAction, encode},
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
        RegistryLoginAction::Remove { registry } => {
            Ok(json!({ "removed": store.remove_registry_login(&registry)? }))
        }
    }
}
