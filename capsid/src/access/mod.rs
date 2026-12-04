use capsid_model::{
    ProjectId,
    access::{Bearer, CreateTokenRequest, Created, Grant, Permission, Principal, Token, TokenId},
    api::ALL_PROJECTS,
    project::Project,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;

use crate::{
    controller::{Context, Request},
    error::{Error, Result},
};

// Who sent a request and the project it acts in; `project` is `None` when a
// cluster admin selected every project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Caller {
    pub(crate) principal: Principal,

    pub(crate) grant: Grant,

    pub(crate) project: Option<Project>,

    pub(crate) expires_at: Option<UnixMillis>,
}

impl Caller {
    // The owner of the daemon's Unix socket, acting in the default project.
    pub(crate) fn root() -> Self {
        Self {
            principal: Principal::Root,
            grant: Grant::Cluster,
            project: Some(Project::default_project(UnixMillis::from_ms(0))),
            expires_at: None,
        }
    }

    pub(crate) fn scope(&self) -> Option<ProjectId> {
        self.project.as_ref().map(|project| project.id)
    }

    pub(crate) fn allows(&self, permission: Permission) -> bool {
        match permission {
            Permission::Internal => self.principal == Principal::Root,
            _ => self.grant.allows(permission),
        }
    }

    pub(crate) fn require(&self, permission: Permission) -> Result<()> {
        if self.allows(permission) {
            return Ok(());
        }

        let action = match permission {
            Permission::Read => "read this project",
            Permission::Output => "read application output in this project",
            Permission::Write => "change resources in this project",
            Permission::ProjectAdmin => "administer this project",
            Permission::ClusterAdmin => "administer the cluster",
            Permission::Internal => "use an internal route",
        };
        Err(Error::denied(format!(
            "{} may not {action}",
            self.principal
        )))
    }
}

pub(crate) fn secret_digest(secret: &str) -> String {
    ContentDigest::of(secret.as_bytes()).hex().to_owned()
}

fn new_secret() -> Result<String> {
    let mut bytes = [0_u8; capsid_model::access::TOKEN_SECRET_BYTES];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| Error::internal("random source failed"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub(crate) fn authenticate(
    store: &ControllerStore,
    bearer: Option<&Bearer>,
    selected: Option<&str>,
    now: UnixMillis,
) -> Result<Caller> {
    let (principal, grant, expires_at) = match bearer {
        None => (Principal::Root, Grant::Cluster, None),
        Some(bearer) => {
            let token = store
                .authenticate_token(bearer.id, &secret_digest(&bearer.secret), now)?
                .ok_or_else(Error::unauthenticated)?;
            (
                Principal::Token {
                    id: token.id,
                    name: token.name,
                },
                token.grant,
                Some(token.expires_at),
            )
        }
    };
    let project = match (grant, selected) {
        (Grant::Cluster, Some(ALL_PROJECTS)) => None,
        (Grant::Cluster, None) => Some(store.get_project(ProjectId::DEFAULT)?),
        (Grant::Cluster, Some(target)) => Some(store.find_project(target)?),
        (Grant::Project { project, .. }, selected) => {
            let owned = store.get_project(project)?;
            if selected.is_some_and(|target| target != owned.name && target != owned.id.to_string())
            {
                return Err(Error::denied(format!(
                    "this token is limited to project {}",
                    owned.name
                )));
            }
            Some(owned)
        }
    };
    Ok(Caller {
        principal,
        grant,
        project,
        expires_at,
    })
}

pub(crate) struct Authenticate {
    pub(crate) bearer: Option<Bearer>,

    pub(crate) project: Option<String>,
}

impl Request for Authenticate {
    type Reply = Caller;

    fn run(self, context: Context<'_>) -> Result<Caller> {
        authenticate(
            context.store,
            self.bearer.as_ref(),
            self.project.as_deref(),
            context.wall,
        )
    }
}

pub(crate) struct CreateToken {
    pub(crate) caller: Caller,

    pub(crate) request: CreateTokenRequest,
}

impl Request for CreateToken {
    type Reply = Created;

    fn run(self, context: Context<'_>) -> Result<Created> {
        let Self { caller, request } = self;
        request.validate()?;
        let store = context.store;
        let (grant, project_name) = match (&request.project, request.role) {
            (Some(target), Some(role)) => {
                let project = store.find_project(target)?;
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

pub(crate) struct ListTokens {
    pub(crate) caller: Caller,
}

impl Request for ListTokens {
    type Reply = Vec<Token>;

    fn run(self, context: Context<'_>) -> Result<Vec<Token>> {
        Ok(context.store.list_tokens(visible(&self.caller)?)?)
    }
}

pub(crate) struct InspectToken {
    pub(crate) caller: Caller,

    pub(crate) target: String,
}

impl Request for InspectToken {
    type Reply = Token;

    fn run(self, context: Context<'_>) -> Result<Token> {
        let scope = match self.caller.grant {
            Grant::Cluster => None,
            Grant::Project { .. } => visible(&self.caller)?,
        };
        Ok(context.store.find_token(&self.target, scope)?)
    }
}

pub(crate) struct RevokeToken {
    pub(crate) caller: Caller,

    pub(crate) target: String,
}

impl Request for RevokeToken {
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

#[cfg(test)]
mod tests;
