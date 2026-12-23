// The bytes of buckets' objects, which live on up to three workers each: the
// steps a writer or a reader sends to a holder, and the ways a write spreads
// a blob over its holders and a read finds one that serves it. The leader
// picks the holders and admits the bucket's access before any step is sent.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use axum::body::{Body, Bytes};
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_model::{
    NodeId, ProjectId, UploadId,
    bucket::{self, HOLDERS, NO_HOLDERS},
    cluster::majority,
};
use capsid_protocol::ContentDigest;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use tokio::time::{self, Instant};

// How long a spread that reached no majority waits to ask again.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

// Who an unexpected reply comes from.
pub const HOLDER: &str = "a holder of the blob";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderRequest {
    pub project: ProjectId,

    // The most bytes one object of the project may hold.
    pub most: u64,

    pub step: BlobStep,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobStep {
    // Adds a piece at `offset` to an upload, which the first piece starts.
    Append {
        upload: UploadId,

        offset: u64,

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
    },

    Discard {
        upload: UploadId,
    },

    // Adds a piece at `offset` of a blob whose digest the writer knows; an
    // empty piece only asks how much is here.
    Receive {
        digest: ContentDigest,

        bytes: u64,

        offset: u64,

        #[serde(with = "capsid_core::encoding")]
        data: Vec<u8>,
    },

    // Copies a blob from the holder `from` for a while, and answers whether
    // it is here.
    Hold {
        digest: ContentDigest,

        bytes: u64,

        from: NodeId,
    },

    // A piece of a blob.
    Read {
        digest: ContentDigest,

        offset: u64,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobReply {
    // How much of an upload or a blob the holder has.
    Held(u64),

    Blob { digest: ContentDigest, bytes: u64 },

    Holding(bool),

    Data(#[serde(with = "capsid_core::encoding")] Vec<u8>),

    Done,
}

pub type Stepping<'a> = Pin<Box<dyn Future<Output = Result<BlobReply>> + Send + 'a>>;

// The way to the workers that hold blobs, this one among them.
pub trait Holders: Send + Sync {
    fn step(&self, holder: NodeId, request: HolderRequest) -> Stepping<'_>;
}

// The worker of `ranked` that has the most of a blob, and how much, which
// keeps it from the sweep there. An earlier worker wins a tie, and one that
// doesn't answer is passed over.
pub async fn taker(
    holders: &dyn Holders,
    project: ProjectId,
    ranked: &[NodeId],
    digest: &ContentDigest,
    bytes: u64,
) -> Result<(NodeId, u64)> {
    let mut best: Option<(NodeId, u64)> = None;
    let mut failure = None;
    for node in ranked {
        let request = HolderRequest {
            project,
            most: bytes,
            step: BlobStep::Receive {
                digest: digest.clone(),
                bytes,
                offset: 0,
                data: Vec::new(),
            },
        };
        let held = match holders.step(*node, request).await {
            Ok(BlobReply::Held(held)) => held,
            Ok(_) => return Err(Error::unexpected_reply(HOLDER)),
            Err(error) => {
                failure = Some(error);
                continue;
            }
        };
        if best.is_none_or(|(_, most)| held > most) {
            best = Some((*node, held));
        }

        if held >= bytes {
            break;
        }
    }
    best.ok_or_else(|| failure.unwrap_or_else(|| Error::busy(NO_HOLDERS)))
}

// Waits until a majority of the first `HOLDERS` of `ranked` holds a blob
// that one of `ranked` has, the others copying it from that one, and answers
// those that do. The ranking changes when a worker joins, so the worker that
// took the bytes need not be among the holders any more.
pub async fn spread(
    holders: &dyn Holders,
    project: ProjectId,
    ranked: &[NodeId],
    digest: &ContentDigest,
    bytes: u64,
) -> Result<Vec<NodeId>> {
    let (source, held) = taker(holders, project, ranked, digest, bytes).await?;
    if held < bytes {
        return Err(Error::busy(
            "no worker has all the bytes of the object; send it again",
        ));
    }

    let chosen = &ranked[..ranked.len().min(HOLDERS)];
    let deadline = Instant::now() + bucket::majority_wait(bytes);
    let mut holding: Vec<NodeId> = chosen
        .iter()
        .copied()
        .filter(|node| *node == source)
        .collect();
    loop {
        for node in chosen {
            if holding.contains(node) {
                continue;
            }

            let request = HolderRequest {
                project,
                most: bytes,
                step: BlobStep::Hold {
                    digest: digest.clone(),
                    bytes,
                    from: source,
                },
            };
            if matches!(
                holders.step(*node, request).await,
                Ok(BlobReply::Holding(true))
            ) {
                holding.push(*node);
            }
        }

        if holding.len() >= majority(chosen.len()) {
            return Ok(holding);
        }

        if Instant::now() >= deadline {
            return Err(Error::timed_out(
                "a majority of the object's workers did not take it in time; send it again",
            ));
        }

        time::sleep(RETRY_INTERVAL).await;
    }
}

// A piece of a blob from the first of `sources` that serves it.
pub async fn read(
    holders: &dyn Holders,
    project: ProjectId,
    sources: &[NodeId],
    digest: &ContentDigest,
    offset: u64,
) -> Result<Vec<u8>> {
    let mut failure = None;
    for node in sources {
        let request = HolderRequest {
            project,
            most: 0,
            step: BlobStep::Read {
                digest: digest.clone(),
                offset,
            },
        };
        match holders.step(*node, request).await {
            Ok(BlobReply::Data(data)) => return Ok(data),
            Ok(_) => return Err(Error::unexpected_reply(HOLDER)),
            Err(error) => failure = Some(error),
        }
    }
    Err(failure.unwrap_or_else(|| Error::busy(format!("no worker holds blob {digest}"))))
}

// The bytes of a blob from `start` to `end`, each piece read from the first
// of `sources` that serves it as the body is sent.
pub fn body(
    holders: Arc<dyn Holders>,
    project: ProjectId,
    sources: Vec<NodeId>,
    digest: ContentDigest,
    start: u64,
    end: u64,
) -> Body {
    let pieces = stream::try_unfold(start, move |offset| {
        let (holders, sources, digest) = (Arc::clone(&holders), sources.clone(), digest.clone());
        async move {
            if offset >= end {
                return Ok(None);
            }

            let mut data = read(holders.as_ref(), project, &sources, &digest, offset).await?;
            if data.is_empty() {
                return Err(Error::internal("an object ended before its size"));
            }

            // A length past `usize` is past the piece too.
            if let Ok(wanted) = usize::try_from(end - offset) {
                data.truncate(wanted);
            }

            let next = offset + len_u64(data.len());
            Ok::<_, Error>(Some((Bytes::from(data), next)))
        }
    });
    Body::from_stream(pieces)
}

#[cfg(test)]
mod tests {
    use std::{array, collections::BTreeMap, sync::Mutex};

    use capsid_core::{sync::lock, testing::Result};

    use super::*;

    // The workers that answer, and how much each has of one blob.
    struct Workers(Mutex<BTreeMap<NodeId, u64>>);

    impl Holders for Workers {
        fn step(&self, holder: NodeId, request: HolderRequest) -> Stepping<'_> {
            let mut holding = lock(&self.0);
            let reply = match (holding.get(&holder).copied(), request.step) {
                (None, _) => Err(Error::busy("no route to the worker")),
                (Some(held), BlobStep::Receive { .. }) => Ok(BlobReply::Held(held)),
                (Some(_), BlobStep::Hold { from, bytes, .. }) => {
                    let copied = holding.get(&from) == Some(&bytes);
                    if copied {
                        holding.insert(holder, bytes);
                    }
                    Ok(BlobReply::Holding(copied))
                }
                (Some(_), _) => Ok(BlobReply::Done),
            };
            Box::pin(async move { reply })
        }
    }

    #[tokio::test]
    async fn test_a_blob_spreads_from_the_worker_that_took_its_bytes() -> Result {
        let ranked: [NodeId; 5] = array::from_fn(|_| NodeId::new());
        let [unreachable, second, third, taker, partial] = ranked;
        let digest = ContentDigest::of(b"one");
        let workers = Workers(Mutex::new(BTreeMap::from([
            (second, 0),
            (third, 0),
            (taker, 3),
            (partial, 1),
        ])));
        let holding = spread(&workers, ProjectId::DEFAULT, &ranked, &digest, 3).await?;
        assert_eq!(holding, [second, third]);

        let workers = Workers(Mutex::new(BTreeMap::from([(second, 0), (partial, 1)])));
        let missing = spread(&workers, ProjectId::DEFAULT, &ranked, &digest, 3).await;
        assert!(missing.is_err());

        // The next piece goes on where the last ones went.
        let found = super::taker(&workers, ProjectId::DEFAULT, &ranked, &digest, 3).await?;
        assert_eq!(found, (partial, 1));
        let reached = [unreachable, second];
        let found = super::taker(&workers, ProjectId::DEFAULT, &reached, &digest, 3).await?;
        assert_eq!(found, (second, 0));
        Ok(())
    }
}
