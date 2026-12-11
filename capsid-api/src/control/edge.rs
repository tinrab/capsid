use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ApiKeyId, Name, RequestId, Valid, Validate as _,
    access::{Action, Object, ObjectKind, Verb},
    edge::{self, ApiKey, CreatedKey, KEY_PREFIX, Route, RouteSpec, Target},
};

use crate::tokens::{Caller, new_secret, secret_digest};

pub(crate) struct Put {
    pub caller: Caller,

    pub name: Name,

    pub spec: RouteSpec,
}

impl Request for Put {
    type Reply = Route;

    // A route to a durable class lets its callers reach the class's objects,
    // so its author reads the class: `durable.read` on it, or on the project
    // before it exists.
    fn run(self, context: Context<'_>) -> Result<Route> {
        if let Target::Durable { durable, .. } = &self.spec.target {
            let read = Action::new(ObjectKind::Durable, Verb::Read);
            let (store, now) = (&*context.store, context.wall);
            match store.find_durable_class(durable.as_str()) {
                Ok(class) => {
                    let object = Object {
                        kind: ObjectKind::Durable,
                        id: class.id.to_string(),
                    };
                    self.caller
                        .require(store, read, &object, Some(class.project), now)?;
                }
                Err(error) if error.is_not_found() => {
                    if !self.caller.holds_here(store, read, now)? {
                        let here = Object::scope(self.caller.acting());
                        return Err(self.caller.denied(read, &here));
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }

        let spec = Valid::create(self.spec)?;
        Ok(context.store.put_route(&self.name, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Route>;

    fn run(self, context: Context<'_>) -> Result<Vec<Route>> {
        Ok(context.store.list_routes()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Route;

    fn run(self, context: Context<'_>) -> Result<Route> {
        Ok(context.store.find_route(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Route;

    fn run(self, context: Context<'_>) -> Result<Route> {
        Ok(context.store.remove_route(&self.target)?)
    }
}

pub(crate) struct ListKeys;

impl Request for ListKeys {
    type Reply = Vec<ApiKey>;

    fn run(self, context: Context<'_>) -> Result<Vec<ApiKey>> {
        Ok(context.store.list_api_keys()?)
    }
}

pub(crate) struct CreateKey {
    pub request: edge::CreateKey,
}

impl Request for CreateKey {
    type Reply = CreatedKey;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request)
    }

    fn run(self, context: Context<'_>) -> Result<CreatedKey> {
        let edge::CreateKey {
            request,
            name,
            grant,
        } = self.request;
        grant.validate()?;
        let secret = format!("{KEY_PREFIX}{}", new_secret()?);
        let key = ApiKey {
            id: ApiKeyId::new(),
            project: context.store.project(),
            name,
            grant,
            created_at: context.wall,
        };
        context
            .store
            .create_api_key(request, &key, &secret_digest(&secret))?;
        Ok(CreatedKey { key, secret })
    }
}

pub(crate) struct RemoveKey {
    pub target: String,
}

impl Request for RemoveKey {
    type Reply = ApiKey;

    fn run(self, context: Context<'_>) -> Result<ApiKey> {
        Ok(context.store.remove_api_key(&self.target)?)
    }
}
