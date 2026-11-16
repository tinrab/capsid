use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, encode},
    error::{Error, Result},
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        store, secret_key, ..
    } = owners;
    match action {
        Action::SecretPut(request) => {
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
        Action::Secrets => encode(store.list_secrets()?),
        Action::Secret(name) => encode(
            store
                .get_secret(&name)?
                .ok_or_else(|| Error::not_found("secret not found"))?,
        ),
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
