use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    RequestId,
    bucket::{
        Bucket, Conditions, CopyObject, CreateRequest, Inspection, ListQuery, Listing, Object,
        Write,
    },
    kind::Owned,
};
use capsid_protocol::ContentDigest;

use crate::control::kinds::Owner;

pub(crate) struct Create {
    pub request: CreateRequest,

    pub owner: Option<Owner>,
}

impl Request for Create {
    type Reply = Bucket;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Bucket> {
        let CreateRequest { request_id, name } = self.request;
        Owner::check(self.owner, context.store)?;
        let bucket = context
            .store
            .create_bucket(request_id, &name, context.wall)?;
        Owner::own(self.owner, context.store, Owned::Bucket(bucket.id))?;
        Ok(bucket)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Bucket>;

    fn run(self, context: Context<'_>) -> Result<Vec<Bucket>> {
        Ok(context.store.list_buckets()?)
    }
}

pub(crate) struct Inspect {
    pub target: String,
}

impl Request for Inspect {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_bucket(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request_id: RequestId,
}

impl Request for Remove {
    type Reply = Bucket;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Bucket> {
        Ok(context.store.remove_bucket(&self.target, self.request_id)?)
    }
}

// Whether the project may write an object of these bytes, before they are
// sent.
pub(crate) struct Admit {
    pub target: String,

    pub digest: ContentDigest,

    pub bytes: u64,
}

impl Request for Admit {
    type Reply = Bucket;

    fn run(self, context: Context<'_>) -> Result<Bucket> {
        let (bucket, _) = context.store.admit_bucket_object(
            &self.target,
            Some(&self.digest),
            Some(self.bytes),
        )?;
        Ok(bucket)
    }
}

pub(crate) struct Put {
    pub target: String,

    pub request_id: Option<RequestId>,

    pub write: Write,
}

impl Request for Put {
    type Reply = Object;

    fn run(self, context: Context<'_>) -> Result<Object> {
        Ok(context
            .store
            .put_object(&self.target, &self.write, self.request_id, context.wall)?)
    }
}

pub(crate) struct Duplicate {
    pub target: String,

    pub request_id: Option<RequestId>,

    pub copy: CopyObject,
}

impl Request for Duplicate {
    type Reply = Object;

    fn run(self, context: Context<'_>) -> Result<Object> {
        Ok(context
            .store
            .copy_object(&self.target, &self.copy, self.request_id, context.wall)?)
    }
}

// The object with its bucket, whose project holds the blob.
pub(crate) struct Head {
    pub target: String,

    pub key: String,
}

impl Request for Head {
    type Reply = (Bucket, Object);

    fn run(self, context: Context<'_>) -> Result<(Bucket, Object)> {
        let bucket = context.store.find_bucket(&self.target)?;
        let object = context.store.find_object(bucket.id, &self.key)?;
        Ok((bucket, object))
    }
}

pub(crate) struct Delete {
    pub target: String,

    pub key: String,

    pub conditions: Conditions,
}

impl Request for Delete {
    type Reply = Option<Object>;

    fn run(self, context: Context<'_>) -> Result<Option<Object>> {
        Ok(context
            .store
            .delete_object(&self.target, &self.key, &self.conditions)?)
    }
}

pub(crate) struct ListObjects {
    pub target: String,

    pub query: ListQuery,
}

impl Request for ListObjects {
    type Reply = Listing;

    fn run(self, context: Context<'_>) -> Result<Listing> {
        Ok(context.store.list_objects(&self.target, &self.query)?)
    }
}
