use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_guest_gateway::blobs::{self, BlobAccess};
use capsid_identity::Voucher;
use capsid_model::{
    NodeId, ProjectId, RequestId, Valid,
    bucket::{
        Bucket, Conditions, CopyRequest, CreateRequest, HOLDERS, Inspection, ListQuery, Listing,
        Object, PutRequest,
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

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_bucket(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Bucket;

    fn run(self, context: Context<'_>) -> Result<Bucket> {
        Ok(context.store.remove_bucket(&self.target)?)
    }
}

// The workers that a write asks for its bytes. A worker that joins between
// the upload and the write takes the place of another, which may be the one
// that has them, so those next in line are asked too.
const RANKED: usize = 2 * HOLDERS;

// Vouches to the holders of a blob for this controller's host, through which
// its API reaches them, and for `holders`, which copy the blob from each other.
fn vouch(
    context: &Context<'_>,
    project: ProjectId,
    access: BlobAccess,
    holders: &[NodeId],
) -> Result<Option<Voucher>> {
    let mut bearers = holders.to_vec();
    if let Some(node) = context.store.authority().signatory().node()
        && !bearers.contains(&node)
    {
        bearers.push(node);
    }
    blobs::vouch(context.store, project, access, bearers, context.wall)
}

// Whether the project may write an object of these bytes, before they are
// sent, and the workers to send them to.
#[derive(Clone)]
pub(crate) struct Admit {
    pub target: String,

    pub digest: ContentDigest,

    pub bytes: u64,
}

// Where the blob of an object goes, once the quota allows it.
pub(crate) struct Admitted {
    pub project: ProjectId,

    // The workers that are to hold it, then those next in line.
    pub ranked: Vec<NodeId>,

    pub voucher: Option<Voucher>,
}

impl Request for Admit {
    type Reply = Admitted;

    fn run(self, context: Context<'_>) -> Result<Admitted> {
        let (bucket, _) = context.store.admit_bucket_object(
            &self.target,
            Some(&self.digest),
            Some(self.bytes),
        )?;
        let ranked =
            context
                .store
                .blob_holders(bucket.project, Some(&self.digest), None, RANKED)?;
        let access = BlobAccess::Write {
            digest: self.digest,
            bytes: self.bytes,
        };
        Ok(Admitted {
            project: bucket.project,
            voucher: vouch(&context, bucket.project, access, &ranked)?,
            ranked,
        })
    }
}

pub(crate) struct Put {
    pub target: String,

    pub request: PutRequest,

    pub holders: Vec<NodeId>,
}

impl Request for Put {
    type Reply = Object;

    fn request_id(&self) -> Option<RequestId> {
        self.request.request_id
    }

    fn run(self, context: Context<'_>) -> Result<Object> {
        let PutRequest { request_id, write } = self.request;
        Ok(context.store.put_object(
            &self.target,
            Valid::create(write)?,
            &self.holders,
            request_id,
            context.wall,
        )?)
    }
}

pub(crate) struct Duplicate {
    pub target: String,

    pub request: CopyRequest,
}

impl Request for Duplicate {
    type Reply = Object;

    fn request_id(&self) -> Option<RequestId> {
        self.request.request_id
    }

    fn run(self, context: Context<'_>) -> Result<Object> {
        let CopyRequest { request_id, copy } = self.request;
        let copy = Valid::create(copy)?;
        Ok(context
            .store
            .copy_object(&self.target, copy, request_id, context.wall)?)
    }
}

pub(crate) struct Head {
    pub target: String,

    pub key: String,
}

// An object, with the project and the workers that hold its blob, and the
// voucher to read it.
pub(crate) struct Located {
    pub project: ProjectId,

    pub object: Object,

    pub holders: Vec<NodeId>,

    pub voucher: Option<Voucher>,
}

impl Request for Head {
    type Reply = Located;

    fn run(self, context: Context<'_>) -> Result<Located> {
        let bucket = context.store.find_bucket(&self.target)?;
        let object = context.store.find_object(bucket.id, &self.key)?;
        let holders = context.store.blob_sources(bucket.project, &object.digest)?;
        let access = BlobAccess::Read {
            digest: object.digest.clone(),
        };
        Ok(Located {
            project: bucket.project,
            voucher: vouch(&context, bucket.project, access, &[])?,
            object,
            holders,
        })
    }
}

// Another voucher for a read that goes on, while an object of the bucket still
// holds the blob.
#[derive(Clone)]
pub(crate) struct ContinueRead {
    pub target: String,

    pub digest: ContentDigest,
}

impl Request for ContinueRead {
    type Reply = Option<Voucher>;

    fn run(self, context: Context<'_>) -> Result<Option<Voucher>> {
        let bucket = context.store.find_bucket(&self.target)?;
        if !context.store.bucket_has_blob(bucket.id, &self.digest)? {
            return Err(Error::not_found(format!(
                "no object of bucket {} holds blob {}",
                bucket.name, self.digest
            )));
        }

        let access = BlobAccess::Read {
            digest: self.digest,
        };
        vouch(&context, bucket.project, access, &[])
    }
}

pub(crate) struct Delete {
    pub target: String,

    pub key: String,

    pub conditions: Conditions,
}

impl Request for Delete {
    type Reply = Object;

    fn run(self, context: Context<'_>) -> Result<Object> {
        context
            .store
            .delete_object(&self.target, &self.key, &self.conditions)?
            .ok_or_else(|| Error::not_found(format!("object {} not found", self.key)))
    }
}

pub(crate) struct ListObjects {
    pub target: String,

    pub query: ListQuery,
}

impl Request for ListObjects {
    type Reply = Listing;

    fn run(self, context: Context<'_>) -> Result<Listing> {
        let query = Valid::create(self.query)?;
        Ok(context.store.list_objects(&self.target, &query)?)
    }
}
