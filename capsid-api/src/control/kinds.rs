use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    CustomObjectId, Name, RequestId, ScriptId, Valid,
    access::{Action, Object, ObjectKind, Verb},
    kind::{self, ApplyObjectRequest, CustomObject, Kind, KindName, Owned, PutKindRequest},
};
use capsid_store::{ControllerStore, Finalizers};

use crate::tokens::Caller;

// The object a kind's script names as the owner of what its request creates.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Owner {
    pub script: ScriptId,

    pub object: CustomObjectId,
}

impl Owner {
    // Refuses the request before it creates anything the object may not own.
    pub(crate) fn check(owner: Option<Self>, store: &ControllerStore) -> Result<()> {
        if let Some(owner) = owner {
            store.check_owner(owner.script, owner.object)?;
        }
        Ok(())
    }

    pub(crate) fn own(
        owner: Option<Self>,
        store: &mut ControllerStore,
        owned: Owned,
    ) -> Result<()> {
        if let Some(owner) = owner {
            store.own(owner.script, owner.object, owned)?;
        }
        Ok(())
    }
}

pub(crate) struct Put {
    pub name: KindName,

    pub request: PutKindRequest,
}

impl Request for Put {
    type Reply = Kind;

    fn run(self, context: Context<'_>) -> Result<Kind> {
        let spec = Valid::create(self.request.spec)?;
        Ok(context.store.put_kind(&self.name, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Kind>;

    fn run(self, context: Context<'_>) -> Result<Vec<Kind>> {
        Ok(context.store.list_kinds()?)
    }
}

pub(crate) struct Get {
    pub name: String,
}

impl Request for Get {
    type Reply = Kind;

    fn run(self, context: Context<'_>) -> Result<Kind> {
        Ok(context.store.find_kind(&self.name)?)
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = Kind;

    fn run(self, context: Context<'_>) -> Result<Kind> {
        Ok(context.store.remove_kind(&self.name)?)
    }
}

pub(crate) struct Apply {
    pub kind: String,

    pub name: Name,

    pub request: ApplyObjectRequest,
}

impl Request for Apply {
    type Reply = CustomObject;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<CustomObject> {
        let request = Valid::create(self.request)?;
        Ok(context
            .store
            .apply_custom_object(&self.kind, &self.name, request, context.wall)?)
    }
}

pub(crate) struct GetObject {
    pub kind: String,

    pub name: String,
}

impl Request for GetObject {
    type Reply = CustomObject;

    fn run(self, context: Context<'_>) -> Result<CustomObject> {
        Ok(context.store.find_custom_object(&self.kind, &self.name)?)
    }
}

pub(crate) struct ListObjects {
    pub kind: String,
}

impl Request for ListObjects {
    type Reply = Vec<CustomObject>;

    fn run(self, context: Context<'_>) -> Result<Vec<CustomObject>> {
        Ok(context.store.list_custom_objects(&self.kind)?)
    }
}

pub(crate) struct RemoveObject {
    pub caller: Caller,

    pub kind: String,

    pub name: String,

    pub request: kind::RemoveObjectRequest,
}

impl Request for RemoveObject {
    type Reply = CustomObject;

    // Dropping the finalizers is for the platform whose script is gone, so it
    // takes `kind.write` on the kind in the project that declares it.
    fn run(self, context: Context<'_>) -> Result<CustomObject> {
        let finalizers = if self.request.force {
            let kind = context.store.find_kind(&self.kind)?;
            let object = Object {
                kind: ObjectKind::Kind,
                id: kind.id.to_string(),
            };
            let write = Action::new(ObjectKind::Kind, Verb::Write);
            self.caller.require(
                context.store,
                write,
                &object,
                Some(kind.project),
                context.wall,
            )?;
            Finalizers::Drop
        } else {
            Finalizers::Await
        };
        Ok(context
            .store
            .remove_custom_object(&self.kind, &self.name, finalizers, context.wall)?)
    }
}
