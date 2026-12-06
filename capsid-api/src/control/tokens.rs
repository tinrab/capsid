use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    ProjectId, TokenId, Validate,
    access::{Bearer, CreateTokenRequest, Created, Grant, Permission, Token},
    time::UnixMillis,
};

use crate::{
    control::projects,
    tokens::{Caller, new_secret, secret_digest},
};

pub(crate) struct Create {
    pub caller: Caller,

    pub request: CreateTokenRequest,
}

impl Request for Create {
    type Reply = Created;

    fn run(self, context: Context<'_>) -> Result<Created> {
        let Self { caller, request } = self;
        request.validate()?;
        let store = context.store;
        let (grant, project_name) = match (&request.project, request.role) {
            (Some(target), Some(role)) => {
                caller.require(Permission::ProjectAdmin)?;
                let project = store.find_project(target)?;
                if !projects::visible(&caller, &project) {
                    return Err(projects::hidden(target));
                }

                (
                    Grant::Project {
                        project: project.id,
                        role,
                    },
                    Some(project.name),
                )
            }
            _ => (Grant::Cluster, None),
        };
        match grant {
            Grant::Cluster => caller.require(Permission::ClusterAdmin)?,
            Grant::Project { .. } => caller.require(Permission::ProjectAdmin)?,
        }

        if !grant.within(caller.grant) {
            return Err(Error::denied(
                "a token can only grant what its creator holds",
            ));
        }

        let secret = new_secret()?;
        let token = Token {
            id: TokenId::new(),
            name: request.name.clone(),
            grant,
            project_name,
            created_at: context.wall,
            expires_at: UnixMillis::from_ms(context.wall.as_ms().saturating_add(request.ttl_ms)),
            created_by: caller.principal.clone(),
            revoked_at: None,
        };
        store.create_token(request.request_id, &token, &secret_digest(&secret))?;
        let bearer = Bearer {
            id: token.id,
            secret,
        }
        .encode();
        Ok(Created { token, bearer })
    }
}

// The tokens a caller may see: a project admin's own project, or every
// token for a cluster admin acting in every project.
fn visible(caller: &Caller) -> Result<Option<ProjectId>> {
    match caller.grant {
        Grant::Cluster => Ok(caller.scope()),
        Grant::Project { project, .. } => {
            caller.require(Permission::ProjectAdmin)?;
            Ok(Some(project))
        }
    }
}

pub(crate) struct List {
    pub caller: Caller,
}

impl Request for List {
    type Reply = Vec<Token>;

    fn run(self, context: Context<'_>) -> Result<Vec<Token>> {
        Ok(context.store.list_tokens(visible(&self.caller)?)?)
    }
}

pub(crate) struct Get {
    pub caller: Caller,

    pub target: String,
}

impl Request for Get {
    type Reply = Token;

    fn run(self, context: Context<'_>) -> Result<Token> {
        let scope = match self.caller.grant {
            Grant::Cluster => None,
            Grant::Project { .. } => visible(&self.caller)?,
        };
        Ok(context.store.find_token(&self.target, scope)?)
    }
}

pub(crate) struct Revoke {
    pub caller: Caller,

    pub target: String,
}

impl Request for Revoke {
    type Reply = Token;

    fn run(self, context: Context<'_>) -> Result<Token> {
        let scope = match self.caller.grant {
            Grant::Cluster => None,
            Grant::Project { .. } => visible(&self.caller)?,
        };
        Ok(context
            .store
            .revoke_token(&self.target, scope, context.wall)?)
    }
}
