use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    RequestId, TokenId, Valid,
    access::{
        Action, Bearer, CreateTokenRequest, Created, Object, ObjectKind, ObjectTarget, Principal,
        Relationship, Subject, Token, Verb,
    },
};
use capsid_store::Scope;

use crate::{
    control::access::{granted, resolve},
    tokens::{Caller, new_secret, secret_digest},
};

const READ: Action = Action::new(ObjectKind::Token, Verb::Read);

const WRITE: Action = Action::new(ObjectKind::Token, Verb::Write);

pub(crate) struct Create {
    pub caller: Caller,

    pub request: CreateTokenRequest,
}

impl Request for Create {
    type Reply = Created;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Created> {
        let Self { caller, request } = self;
        let request = Valid::create(request)?;
        let store = context.store;
        let now = context.wall;
        // A token lives in the project of the object its role is granted on,
        // or in no project for a role on the cluster.
        let target = request
            .on
            .clone()
            .unwrap_or_else(ObjectTarget::selected_project);
        let resolved = resolve(store, &caller, &target, now)?;
        granted(store, &caller, &resolved, request.role.as_str(), now)?;
        let project = resolved.project;
        caller.require(store, WRITE, &Object::scope(project), project, now)?;
        let id = TokenId::new();
        let relationship = Relationship {
            object: resolved.object,
            project,
            object_name: Some(resolved.name),
            role: request.role.clone(),
            subject: Subject::Token { id },
            subject_name: Some(request.name.to_string()),
            created_at: now,
            created_by: caller.principal.clone(),
            expires_at: None,
        };
        let project_name = project
            .map(|project| store.find_project(project))
            .transpose()?
            .map(|project| project.path);
        let secret = new_secret()?;
        let token = Token {
            id,
            name: request.name.clone(),
            project,
            project_name,
            created_at: now,
            expires_at: now.after(request.ttl_ms),
            created_by: caller.principal.clone(),
            revoked_at: None,
        };
        store.create_token(
            request.request_id,
            &token,
            &secret_digest(&secret),
            Some(&relationship),
        )?;
        let bearer = Bearer::Token { id, secret }.encode();
        Ok(Created { token, bearer })
    }
}

// The tokens a caller may see: those of the projects it selected, with the
// cluster's when it selected every project; both need `token.read` there.
fn visible(context: &Context<'_>, caller: &Caller) -> Result<Scope> {
    if !caller.holds_here(context.store, READ, context.wall)? {
        return Err(caller.denied(READ, &Object::scope(caller.acting())));
    }
    Ok(caller.scope)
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
            Scope::All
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
        let token = context.store.find_token(&self.target, self.caller.scope)?;
        self.caller.require(
            context.store,
            WRITE,
            &Object::scope(token.project),
            token.project,
            context.wall,
        )?;
        Ok(context
            .store
            .revoke_token(&self.target, self.caller.scope, context.wall)?)
    }
}
