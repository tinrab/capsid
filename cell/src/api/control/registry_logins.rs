//! Registry logins.
use super::Owners;
use crate::api::{Action, ApiError, encode};
use serde_json::{Value, json};

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners { store, .. } = owners;
    match action {
        Action::RegistryLoginPut(login) => {
            store.put_registry_login(&login)?;
            encode(login)
        }
        Action::RegistryLogins => encode(store.registry_logins()?),
        Action::RegistryLoginRemove(registry) => {
            Ok(json!({ "removed": store.remove_registry_login(&registry)? }))
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
