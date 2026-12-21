use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    OidcId, Valid,
    oidc::{DEFAULT_NAME_CLAIM, DEFAULT_SESSION_TTL_MS, Provider, ProviderSpec, ProviderUpdate},
};

use crate::tokens::Caller;

// A provider of the caller's project, or of the cluster when it selected
// every project.
pub(crate) struct Create {
    pub caller: Caller,

    pub spec: ProviderSpec,
}

impl Request for Create {
    type Reply = Provider;

    fn run(self, context: Context<'_>) -> Result<Provider> {
        let Self { caller, spec } = self;
        let spec = Valid::create(spec)?.into_inner();
        let provider = Provider {
            id: OidcId::new(),
            name: spec.name,
            project: caller.acting(),
            project_name: caller.project.map(|project| project.path),
            issuer: spec.issuer,
            client_id: spec.client_id,
            has_secret: spec.client_secret.is_some(),
            scopes: spec.scopes,
            name_claim: spec
                .name_claim
                .unwrap_or_else(|| DEFAULT_NAME_CLAIM.to_owned()),
            groups_claim: spec.groups_claim,
            domains: spec.domains,
            roots: spec.roots,
            session_ttl_ms: spec.session_ttl_ms.unwrap_or(DEFAULT_SESSION_TTL_MS),
            browser: spec.browser,
            created_at: context.wall,
            created_by: caller.principal,
        };
        context
            .store
            .create_oidc(context.keyring, &provider, spec.client_secret.as_deref())?;
        Ok(provider)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Provider>;

    fn run(self, context: Context<'_>) -> Result<Vec<Provider>> {
        Ok(context.store.list_oidc()?)
    }
}

pub(crate) struct Inspect {
    pub target: String,
}

impl Request for Inspect {
    type Reply = Provider;

    fn run(self, context: Context<'_>) -> Result<Provider> {
        Ok(context.store.find_oidc(&self.target)?)
    }
}

pub(crate) struct Update {
    pub target: String,

    pub update: ProviderUpdate,
}

impl Request for Update {
    type Reply = Provider;

    fn run(self, context: Context<'_>) -> Result<Provider> {
        Ok(context
            .store
            .update_oidc(context.keyring, &self.target, &self.update)?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Provider;

    fn run(self, context: Context<'_>) -> Result<Provider> {
        Ok(context.store.remove_oidc(&self.target)?)
    }
}
