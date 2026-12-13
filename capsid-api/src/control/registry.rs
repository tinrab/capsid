use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::RegistryReference;
use capsid_preparation::pull::registry_login;
use capsid_registry::{Credentials, RegistryClient};

// The registry client and the project's login for pushing or pulling an
// artifact.
pub(crate) struct Access {
    pub reference: RegistryReference,
}

pub(crate) struct RegistryAccess {
    pub client: RegistryClient,

    pub credentials: Option<Credentials>,
}

impl Request for Access {
    type Reply = RegistryAccess;

    fn run(self, context: Context<'_>) -> Result<RegistryAccess> {
        access(&context, &self.reference)
    }
}

// The client and the login of the request's project for `reference`.
pub(crate) fn access(
    context: &Context<'_>,
    reference: &RegistryReference,
) -> Result<RegistryAccess> {
    Ok(RegistryAccess {
        client: context.pulls.client(),
        credentials: registry_login(
            context.store,
            context.keyring,
            context.store.project(),
            reference,
        )?,
    })
}
