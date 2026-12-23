use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::Value;
use capsid_model::{
    RequestId, SECRET_NAME, SecretReference,
    api::{SecretInspection, SecretMetadata, SecretShareRequest},
    restarts_on_change,
};
use capsid_protocol::secrets::Delivery;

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
        SECRET_NAME.validate(&self.name)?;
        Ok(context.store.put_secret(
            self.request_id,
            context.keyring,
            &self.name,
            self.expected,
            self.value.expose(),
            context.wall,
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
    type Reply = SecretInspection;

    fn run(self, context: Context<'_>) -> Result<SecretInspection> {
        SECRET_NAME.validate(&self.name)?;
        Ok(context.store.inspect_secret(&self.name)?)
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = SecretMetadata;

    fn run(self, context: Context<'_>) -> Result<SecretMetadata> {
        SECRET_NAME.validate(&self.name)?;
        Ok(context.store.remove_secret(&self.name)?)
    }
}

pub(crate) struct Share {
    pub name: String,

    pub request: SecretShareRequest,
}

impl Request for Share {
    type Reply = SecretMetadata;

    fn run(self, context: Context<'_>) -> Result<SecretMetadata> {
        SECRET_NAME.validate(&self.name)?;
        Ok(context
            .store
            .share_secret(&self.name, self.request.shared, context.wall)?)
    }
}

// Only a service's replicas restart one at a time when a secret changes; a
// lone instance or a job run has nothing to replace it.
pub(crate) fn require_no_restart(secrets: &Delivery) -> Result<()> {
    if restarts_on_change(secrets) {
        return Err(Error::invalid(
            "a secret that restarts on change needs a service; deploy it with `capsid deploy`",
        ));
    }
    Ok(())
}
