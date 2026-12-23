use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, RequestId, Valid,
    kms::{Answer, KeySpec, KeyUpdate, KmsKey, Operation},
};

pub(crate) struct Create {
    pub spec: KeySpec,
}

impl Request for Create {
    type Reply = KmsKey;

    fn run(self, context: Context<'_>) -> Result<KmsKey> {
        let spec = Valid::create(self.spec)?;
        Ok(context
            .store
            .create_kms_key(context.keyring, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<KmsKey>;

    fn run(self, context: Context<'_>) -> Result<Vec<KmsKey>> {
        Ok(context.store.list_kms_keys()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = KmsKey;

    fn run(self, context: Context<'_>) -> Result<KmsKey> {
        Ok(context.store.find_kms_key(&self.target)?)
    }
}

pub(crate) struct Update {
    pub target: String,

    pub update: KeyUpdate,
}

impl Request for Update {
    type Reply = KmsKey;

    fn run(self, context: Context<'_>) -> Result<KmsKey> {
        let update = Valid::create(self.update)?;
        Ok(context.store.update_kms_key(&self.target, update)?)
    }
}

pub(crate) struct Rotate {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Rotate {
    type Reply = KmsKey;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<KmsKey> {
        Ok(context.store.rotate_kms_key(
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
    type Reply = KmsKey;

    fn run(self, context: Context<'_>) -> Result<KmsKey> {
        Ok(context.store.remove_kms_key(&self.target)?)
    }
}

pub(crate) struct Use {
    pub target: String,

    pub operation: Operation,
}

impl Request for Use {
    type Reply = Answer;

    fn run(self, context: Context<'_>) -> Result<Answer> {
        let operation = Valid::create(self.operation)?;
        let scope = context.store.scope();
        Ok(context
            .store
            .use_kms_key(context.keyring, scope, &self.target, &operation)?)
    }
}
