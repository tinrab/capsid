use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, RequestId, Valid,
    ca::{Authority, AuthoritySpec, AuthorityUpdate, Bundle, CertificateKind, SignRequest, Signed},
};
use capsid_protocol::identity::{IssueRequest, Issued};

pub(crate) struct Create {
    pub spec: AuthoritySpec,
}

impl Request for Create {
    type Reply = Authority;

    fn run(self, context: Context<'_>) -> Result<Authority> {
        let spec = Valid::create(self.spec)?;
        Ok(context
            .store
            .create_ca(context.keyring, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Authority>;

    fn run(self, context: Context<'_>) -> Result<Vec<Authority>> {
        Ok(context.store.list_cas()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Authority;

    fn run(self, context: Context<'_>) -> Result<Authority> {
        Ok(context.store.find_ca(&self.target)?)
    }
}

pub(crate) struct Update {
    pub target: String,

    pub update: AuthorityUpdate,
}

impl Request for Update {
    type Reply = Authority;

    fn run(self, context: Context<'_>) -> Result<Authority> {
        Ok(context.store.update_ca(&self.target, &self.update)?)
    }
}

pub(crate) struct Rotate {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Rotate {
    type Reply = Authority;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Authority> {
        Ok(context.store.rotate_ca(
            context.keyring,
            &self.target,
            self.request.request_id,
            context.wall,
        )?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Authority;

    fn run(self, context: Context<'_>) -> Result<Authority> {
        Ok(context.store.remove_ca(&self.target)?)
    }
}

pub(crate) struct Issue {
    pub target: String,

    pub request: IssueRequest,
}

impl Request for Issue {
    type Reply = Issued;

    fn run(self, context: Context<'_>) -> Result<Issued> {
        let scope = context.store.scope();
        Ok(context.store.issue_ca_certificate(
            context.keyring,
            scope,
            &self.target,
            &self.request,
            context.wall,
        )?)
    }
}

// A user certificate of an SSH authority.
pub(crate) struct Sign {
    pub target: String,

    pub request: SignRequest,
}

impl Request for Sign {
    type Reply = Signed;

    fn run(self, context: Context<'_>) -> Result<Signed> {
        let scope = context.store.scope();
        Ok(context.store.sign_ca_ssh_certificate(
            context.keyring,
            scope,
            &self.target,
            CertificateKind::User,
            &self.request,
            context.wall,
        )?)
    }
}

pub(crate) struct ReadBundle {
    pub target: String,
}

impl Request for ReadBundle {
    type Reply = Bundle;

    fn run(self, context: Context<'_>) -> Result<Bundle> {
        let scope = context.store.scope();
        Ok(Bundle {
            bundle: context.store.ca_bundle(scope, &self.target, context.wall)?,
        })
    }
}
