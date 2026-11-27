use cell_model::{RequestId, SecretReference};
use cell_model::api::SecretMetadata;

use crate::{
    controller::{Context, Request},
    error::{Error, Result},
    secrets::Value,
};

pub(crate) struct Put {
    pub(crate) name: String,

    pub(crate) request_id: RequestId,

    pub(crate) expected: Option<SecretReference>,

    pub(crate) value: Value,
}

impl Request for Put {
    type Reply = SecretMetadata;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<SecretMetadata> {
        let Context {
            store, secret_key, ..
        } = context;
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
    type Reply = Vec<SecretMetadata>;

    fn run(self, context: Context<'_>) -> Result<Vec<SecretMetadata>> {
        Ok(context.store.list_secrets()?)
    }
}

pub(crate) struct Get {
    pub(crate) name: String,
}

impl Request for Get {
    type Reply = SecretMetadata;

    fn run(self, context: Context<'_>) -> Result<SecretMetadata> {
        context
            .store
            .get_secret(&self.name)?
            .ok_or_else(|| Error::not_found("secret not found"))
    }
}
