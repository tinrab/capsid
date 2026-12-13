use capsid_cluster_protocol::{Call, Route};
use capsid_model::{AttemptId, InstanceId, Name, UploadId, cluster::WorkerSession};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

// A step in moving the bytes of an object of a bucket between a guest and
// the leader, which keeps uploads and serves reads.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobRequest {
    pub session: WorkerSession,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub bucket: Name,

    pub step: BlobStep,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobStep {
    // Adds a piece at `offset` to an upload, which the first piece starts.
    // `bytes` is the size of the whole object, when the guest said it.
    Append {
        upload: UploadId,

        offset: u64,

        #[serde(default)]
        bytes: Option<u64>,

        #[serde(with = "capsid_core::encoding")]
        data: Vec<u8>,
    },

    // Ends an upload as a blob.
    Finish {
        upload: UploadId,
    },

    // Writes the blobs of a multipart upload's parts, in order, as one blob.
    Join {
        upload: UploadId,

        parts: Vec<ContentDigest>,

        bytes: u64,
    },

    // Asks the other controllers once to hold a blob.
    Spread {
        digest: ContentDigest,

        bytes: u64,
    },

    Discard {
        upload: UploadId,
    },

    // A piece of a blob that an object of the bucket holds.
    Read {
        digest: ContentDigest,

        bytes: u64,

        offset: u64,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobReply {
    // How much of an upload the leader holds.
    Held(u64),

    Blob {
        digest: ContentDigest,

        bytes: u64,
    },

    // Whether a majority of controllers holds the blob.
    Spread(bool),

    Data(#[serde(with = "capsid_core::encoding")] Vec<u8>),

    Done,
}

impl Call for BlobRequest {
    type Reply = BlobReply;

    fn route(&self) -> Route {
        Route::BucketBlob
    }
}
