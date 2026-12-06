use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ProjectId, TokenId, Validate,
    access::{
        Action, Bearer, CreateTokenRequest, Created, Object, ObjectKind, ObjectTarget, Principal,
        Relationship, Subject, Token, Verb,
    },
    time::UnixMillis,
};

use crate::{
    control::access::{granted, resolve},
    tokens::{Caller, new_secret, secret_digest},
};

const READ: Action = Action::new(ObjectKind::Token, Verb::Read);

const WRITE: Action = Action::new(ObjectKind::Token, Verb::Write);

fn object_of(project: Option<ProjectId>) -> Object {
    project.map_or_else(Object::cluster, Object::project)
}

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
        let now = context.wall;
        let id = TokenId::new();
        // A token lives in the project of the object its role is granted on,
        // in no project for a role on the cluster, and in the selected
        // project without a role.
        let (project, relationship) = match &request.role {
            None => (caller.scope(), None),
            Some(role) => {
                let target = request
                    .on
                    .clone()
                    .unwrap_or_else(ObjectTarget::selected_project);
                let resolved = resolve(store, &caller, &target, now)?;
                let relationship = Relationship {
                    object: resolved.object.clone(),
                    project: resolved.project,
                    object_name: Some(resolved.name.clone()),
                    role: role.clone(),
                    subject: Subject::Token { id },
                    subject_name: Some(request.name.clone()),
                    created_at: now,
                    created_by: caller.principal.clone(),
                    expires_at: None,
                };
                granted(store, &caller, &resolved, role, now)?;
                (resolved.project, Some(relationship))
            }
        };
        caller.require(store, WRITE, &object_of(project), project, now)?;
        let project_name = project
            .map(|project| store.get_project(project))
            .transpose()?
            .map(|project| project.name);
        let secret = new_secret()?;
        let token = Token {
            id,
            name: request.name.clone(),
            project,
            project_name,
            created_at: now,
            expires_at: UnixMillis::from_ms(now.as_ms().saturating_add(request.ttl_ms)),
            created_by: caller.principal.clone(),
            revoked_at: None,
        };
        store.create_token(
            request.request_id,
            &token,
            &secret_digest(&secret),
            relationship.as_ref(),
        )?;
        let bearer = Bearer { id, secret }.encode();
        Ok(Created { token, bearer })
    }
}

// The tokens a caller may see: those of its selected project, or every token
// when it selected every project; both need `token.read` there.
fn visible(context: &Context<'_>, caller: &Caller) -> Result<Option<ProjectId>> {
    if !caller.holds_here(context.store, READ, context.wall)? {
        return Err(caller.denied(READ, &object_of(caller.scope())));
    }
    Ok(caller.scope())
}

pub(crate) struct List {
    pub caller: Caller,
}

impl Request for List {
    type Reply = Vec<Token>;

    fn run(self, context: Context<'_>) -> Result<Vec<Token>> {
        let scope = visible(&context, &self.caller)?;
        Ok(context.store.list_tokens(scope)?)
    }
}

pub(crate) struct Get {
    pub caller: Caller,

    pub target: String,
}

impl Request for Get {
    type Reply = Token;

    fn run(self, context: Context<'_>) -> Result<Token> {
        // A caller always sees itself.
        let own = matches!(
            &self.caller.principal,
            Principal::Token { id, .. } if id.to_string() == self.target
        );
        let scope = if own {
            None
        } else {
            visible(&context, &self.caller)?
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
        let token = context
            .store
            .find_token(&self.target, self.caller.scope())?;
        self.caller.require(
            context.store,
            WRITE,
            &object_of(token.project),
            token.project,
            context.wall,
        )?;
        Ok(context
            .store
            .revoke_token(&self.target, self.caller.scope(), context.wall)?)
    }
}
