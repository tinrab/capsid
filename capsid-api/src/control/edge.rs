use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ApiKeyId, Name, RequestId, Valid, Validate as _,
    edge::{self, ApiKey, CreatedKey, KEY_PREFIX, Route, RouteSpec},
};

use crate::tokens::{new_secret, secret_digest};

pub(crate) struct Put {
    pub name: Name,

    pub spec: RouteSpec,
}

impl Request for Put {
    type Reply = Route;

    fn run(self, context: Context<'_>) -> Result<Route> {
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
