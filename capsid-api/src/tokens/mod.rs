use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    ProjectId,
    access::{Bearer, Grant, Permission, Principal},
    api::ALL_PROJECTS,
    project::Project,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;

// Who sent a request and the project it acts in; `project` is `None` when a
// cluster admin selected every project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Caller {
    pub principal: Principal,

    pub grant: Grant,

    pub project: Option<Project>,

    pub expires_at: Option<UnixMillis>,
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

pub(crate) fn new_secret() -> Result<String> {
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
    pub bearer: Option<Bearer>,

    pub project: Option<String>,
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

#[cfg(test)]
mod tests;
