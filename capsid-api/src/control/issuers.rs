use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::issuer::{
    Credential, Issuer, IssuerInspection, IssuerSpec, validate_issuer_name,
};

pub(crate) struct Put {
    pub name: String,

    pub spec: IssuerSpec,
}

impl Request for Put {
    type Reply = Issuer;

    fn run(self, context: Context<'_>) -> Result<Issuer> {
        validate_issuer_name(&self.name)?;
        Ok(context.store.put_issuer(&self.name, self.spec)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Issuer>;

    fn run(self, context: Context<'_>) -> Result<Vec<Issuer>> {
        Ok(context.store.list_issuers()?)
    }
}

pub(crate) struct Inspect {
    pub name: String,
}

impl Request for Inspect {
    type Reply = IssuerInspection;

    fn run(self, context: Context<'_>) -> Result<IssuerInspection> {
        validate_issuer_name(&self.name)?;
        Ok(context.store.inspect_issuer(&self.name)?)
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = Issuer;

    fn run(self, context: Context<'_>) -> Result<Issuer> {
        validate_issuer_name(&self.name)?;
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
        Ok(context.store.instance_credentials(instance.id)?)
    }
}
