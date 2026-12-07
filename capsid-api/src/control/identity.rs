use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::identity::{Discovery, Jwks, RotateRequest, Settings, SettingsUpdate, Status};

pub(crate) struct Inspect;

impl Request for Inspect {
    type Reply = Status;

    fn run(self, context: Context<'_>) -> Result<Status> {
        Ok(context.store.identity_status()?)
    }
}

pub(crate) struct Set {
    pub update: SettingsUpdate,
}

impl Request for Set {
    type Reply = Settings;

    fn run(self, context: Context<'_>) -> Result<Settings> {
        Ok(context.store.set_identity_settings(&self.update)?)
    }
}

pub(crate) struct Rotate {
    pub request: RotateRequest,
}

impl Request for Rotate {
    type Reply = Status;

    fn run(self, context: Context<'_>) -> Result<Status> {
        let root = context.keyring.root()?;
        Ok(context
            .store
            .rotate_identity(&root, &self.request, context.wall)?)
    }
}

pub(crate) struct Discover;

impl Request for Discover {
    type Reply = Discovery;

    fn run(self, context: Context<'_>) -> Result<Discovery> {
        Ok(context.store.identity_discovery()?)
    }
}

pub(crate) struct Keys;

impl Request for Keys {
    type Reply = Jwks;

    fn run(self, context: Context<'_>) -> Result<Jwks> {
        Ok(context.store.identity_jwks()?)
    }
}
