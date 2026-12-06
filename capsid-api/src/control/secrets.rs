use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::Value;
use capsid_model::{RequestId, SecretReference, api::SecretMetadata};

pub(crate) struct Put {
    pub name: String,

    pub request_id: RequestId,

    pub expected: Option<SecretReference>,

    pub value: Value,
}

impl Request for Put {
    type Reply = SecretMetadata;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<SecretMetadata> {
        let key = context
            .secret_key
            .ok_or_else(|| Error::busy("managed secrets require daemon --secret-key-file"))?;
        Ok(context.store.put_secret(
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
    pub name: String,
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

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = SecretMetadata;

    fn run(self, context: Context<'_>) -> Result<SecretMetadata> {
        Ok(context.store.remove_secret(&self.name)?)
    }
}
