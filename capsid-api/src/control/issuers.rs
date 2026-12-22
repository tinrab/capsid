use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    Name, Valid,
    issuer::{Credential, Issuer, IssuerInspection, PutIssuerRequest},
};

pub(crate) struct Put {
    pub name: Name,

    pub request: PutIssuerRequest,
}

impl Request for Put {
    type Reply = Issuer;

    fn run(self, context: Context<'_>) -> Result<Issuer> {
        let spec = Valid::create(self.request.spec)?;
        Ok(context.store.put_issuer(&self.name, spec)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Issuer>;

    fn run(self, context: Context<'_>) -> Result<Vec<Issuer>> {
        Ok(context.store.list_issuers()?)
    }
}

pub(crate) struct Get {
    pub name: Name,
}

impl Request for Get {
    type Reply = IssuerInspection;

    fn run(self, context: Context<'_>) -> Result<IssuerInspection> {
        Ok(context.store.inspect_issuer(&self.name)?)
    }
}

pub(crate) struct Remove {
    pub name: Name,
}

impl Request for Remove {
    type Reply = Issuer;

    fn run(self, context: Context<'_>) -> Result<Issuer> {
        Ok(context.store.remove_issuer(&self.name)?)
    }
}

pub(crate) struct InstanceCredentials {
    pub target: String,
}

impl Request for InstanceCredentials {
    type Reply = Vec<Credential>;

    fn run(self, context: Context<'_>) -> Result<Vec<Credential>> {
        let instance = context.store.find_instance(&self.target)?;
        Ok(context.store.list_instance_credentials(instance.id)?)
    }
}
