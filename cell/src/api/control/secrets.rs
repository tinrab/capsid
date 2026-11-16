use serde_json::Value;

use super::Owners;
use crate::{
    api::{SecretAction, encode},
    error::{Error, Result},
};

pub(crate) fn dispatch(action: SecretAction, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        store, secret_key, ..
    } = owners;
    match action {
        SecretAction::Put { request } => {
            let key = secret_key
                .ok_or_else(|| Error::busy("managed secrets require daemon --secret-key-file"))?;
            encode(store.put_secret(
                request.request_id,
                key,
                &request.name,
                request.expected,
                request.value.expose(),
            )?)
        }
        SecretAction::List => encode(store.list_secrets()?),
        SecretAction::Get { name } => encode(
            store
                .get_secret(&name)?
                .ok_or_else(|| Error::not_found("secret not found"))?,
        ),
    }
}
