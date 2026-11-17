use cell_model::{RequestId, SecretReference};

use super::{Owners, Request};
use crate::{
    error::{Error, Result},
    secrets::{Metadata, Value},
};

pub(crate) struct Put {
    pub(crate) name: String,

    pub(crate) request_id: RequestId,

    pub(crate) expected: Option<SecretReference>,

    pub(crate) value: Value,
}

impl Request for Put {
    type Reply = Metadata;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<Metadata> {
        let Owners {
            store, secret_key, ..
        } = owners;
        let key = secret_key
            .ok_or_else(|| Error::busy("managed secrets require daemon --secret-key-file"))?;
        Ok(store.put_secret(
            self.request_id,
            key,
            &self.name,
            self.expected,
            self.value.expose(),
        )?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Metadata>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Metadata>> {
        Ok(owners.store.list_secrets()?)
    }
}

pub(crate) struct Get {
    pub(crate) name: String,
}

impl Request for Get {
    type Reply = Metadata;

    fn run(self, owners: Owners<'_>) -> Result<Metadata> {
        owners
            .store
            .get_secret(&self.name)?
            .ok_or_else(|| Error::not_found("secret not found"))
    }
}
