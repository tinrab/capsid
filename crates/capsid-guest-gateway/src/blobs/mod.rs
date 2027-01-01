// The bytes of buckets' objects, which live on up to three workers each: the
// steps a writer or a reader sends to a holder, and the ways a write spreads
// a blob over its holders and a read finds one that serves it. The leader
// picks the holders and admits the bucket's access before any step is sent,
// and signs a voucher for it, which holders check.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use axum::body::{Body, Bytes};
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_identity::{Purpose, Vouched, Voucher};
use capsid_model::{
    NodeId, ProjectId, UploadId,
    bucket::{self, HOLDERS, NO_HOLDERS},
    cluster::majority,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use tokio::time::{self, Instant};

// How long a spread that reached no majority waits to ask again.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

// How long a voucher for blobs lasts, and how old it gets before a transfer
// that still runs asks for another.
pub const VOUCHER_TTL: Duration = Duration::from_hours(1);

const RENEWAL_INTERVAL: Duration = Duration::from_mins(30);

// Who an unexpected reply comes from.
pub const HOLDER: &str = "a holder of the blob";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderRequest {
    pub project: ProjectId,

    // The most bytes one object of the project may hold.
    pub most: u64,

    pub step: BlobStep,

    // None when a controller without a cluster admitted it, whose only holder
    // is its own host.
    pub voucher: Option<Voucher>,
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

// What a voucher lets its bearers do with blobs of a project, on the workers
// that hold them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobGrant {
    pub project: ProjectId,

    pub access: BlobAccess,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobAccess {
    // One upload of at most `most` bytes, sent in pieces or joined from blobs.
    Upload { upload: UploadId, most: u64 },

    // The blob of an object that is being written: its bytes, and the copies
    // that its holders make from each other.
    Write { digest: ContentDigest, bytes: u64 },

    Read { digest: ContentDigest },
}

impl Vouched for BlobGrant {
    const PURPOSE: Purpose = Purpose::Blob;
}

impl BlobGrant {
    pub fn check(&self, request: &HolderRequest) -> Result<()> {
        let covered = match (&self.access, &request.step) {
            (
                BlobAccess::Upload { upload, most },
                BlobStep::Append { upload: sent, .. }
                | BlobStep::Finish { upload: sent }
                | BlobStep::Join { upload: sent, .. }
                | BlobStep::Discard { upload: sent },
            ) => sent == upload && request.most <= *most,
            (
                BlobAccess::Write { digest, bytes },
                BlobStep::Receive {
                    digest: sent,
                    bytes: size,
                    ..
                }
                | BlobStep::Hold {
                    digest: sent,
                    bytes: size,
                    ..
                },
            ) => sent == digest && size == bytes,
            (
                BlobAccess::Write { digest, .. } | BlobAccess::Read { digest },
                BlobStep::Read { digest: asked, .. },
            ) => asked == digest,
            _ => false,
        };
        if covered && request.project == self.project {
            return Ok(());
        }
        Err(Error::denied(
            "the voucher doesn't cover this step on the bucket's blobs",
        ))
    }
}

// Lets `bearers` do what `access` says with the blobs of `project`. A
// controller without a cluster signs nothing, and holds every blob itself.
pub fn vouch(
    store: &ControllerStore,
    project: ProjectId,
    access: BlobAccess,
    bearers: Vec<NodeId>,
    now: UnixMillis,
) -> Result<Option<Voucher>> {
    let signatory = store.authority().signatory();
    if signatory.node().is_none() {
        return Ok(None);
    }

    let grant = BlobGrant { project, access };
    Ok(Some(signatory.sign(grant, bearers, now, VOUCHER_TTL)?))
}

pub type Stepping<'a> = Pin<Box<dyn Future<Output = Result<BlobReply>> + Send + 'a>>;

// The way to the workers that hold blobs, this one among them.
pub trait Holders: Send + Sync {
    fn step(&self, holder: NodeId, request: HolderRequest) -> Stepping<'_>;
}

// What the leader answers when it admits a transfer again.
pub type Admitting = Pin<Box<dyn Future<Output = Result<Option<Voucher>>> + Send>>;

// The steps of one admitted transfer, which shows its voucher with each and
// asks for another before that one ends.
pub struct Transfer {
    holders: Arc<dyn Holders>,

    project: ProjectId,

    voucher: Option<Voucher>,

    admitted_at: Instant,

    admit: Box<dyn Fn() -> Admitting + Send + Sync>,
}

impl Transfer {
    pub fn new(
        holders: Arc<dyn Holders>,
        project: ProjectId,
        voucher: Option<Voucher>,
        admit: impl Fn() -> Admitting + Send + Sync + 'static,
    ) -> Self {
        Self {
            holders,
            project,
            voucher,
            admitted_at: Instant::now(),
            admit: Box::new(admit),
        }
    }

    // `most` is the most bytes that the upload may have.
    pub async fn step(&mut self, holder: NodeId, most: u64, step: BlobStep) -> Result<BlobReply> {
        // The voucher it has is good for a while yet when the leader doesn't
        // answer, or no longer admits the transfer.
        if self.admitted_at.elapsed() >= RENEWAL_INTERVAL
            && let Ok(voucher) = (self.admit)().await
        {
            self.voucher = voucher;
            self.admitted_at = Instant::now();
        }

        let request = HolderRequest {
            project: self.project,
            most,
            step,
            voucher: self.voucher.clone(),
        };
        self.holders.step(holder, request).await
    }

    // The worker of `ranked` that has the most of a blob, and how much, which
    // keeps it from the sweep there. An earlier worker wins a tie, and one that
    // doesn't answer is passed over.
    pub async fn taker(
        &mut self,
        ranked: &[NodeId],
        digest: &ContentDigest,
        bytes: u64,
    ) -> Result<(NodeId, u64)> {
        let mut best: Option<(NodeId, u64)> = None;
        let mut failure = None;
        for node in ranked {
            let ask = BlobStep::Receive {
                digest: digest.clone(),
                bytes,
                offset: 0,
                data: Vec::new(),
            };
            let held = match self.step(*node, bytes, ask).await {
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
    // that one of `ranked` has, the others copying it from that one, and
    // answers those that do. The ranking changes when a worker joins, so the
    // worker that took the bytes need not be among the holders any more.
    pub async fn spread(
        &mut self,
        ranked: &[NodeId],
        digest: &ContentDigest,
        bytes: u64,
    ) -> Result<Vec<NodeId>> {
        let (source, held) = self.taker(ranked, digest, bytes).await?;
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

                let hold = BlobStep::Hold {
                    digest: digest.clone(),
                    bytes,
                    from: source,
                };
                if matches!(
                    self.step(*node, bytes, hold).await,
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
    async fn read(
        &mut self,
        sources: &[NodeId],
        digest: &ContentDigest,
        offset: u64,
    ) -> Result<Vec<u8>> {
        let mut failure = None;
        for node in sources {
            let read = BlobStep::Read {
                digest: digest.clone(),
                offset,
            };
            match self.step(*node, 0, read).await {
                Ok(BlobReply::Data(data)) => return Ok(data),
                Ok(_) => return Err(Error::unexpected_reply(HOLDER)),
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.unwrap_or_else(|| Error::busy(format!("no worker holds blob {digest}"))))
    }

    // The next piece of a blob from `offset` on, up to `end`.
    async fn piece(
        &mut self,
        sources: &[NodeId],
        digest: &ContentDigest,
        offset: u64,
        end: u64,
    ) -> Result<Option<Bytes>> {
        if offset >= end {
            return Ok(None);
        }

        let mut data = self.read(sources, digest, offset).await?;
        if data.is_empty() {
            return Err(Error::internal("an object ended before its size"));
        }

        // A length past `usize` is past the piece too.
        if let Ok(wanted) = usize::try_from(end - offset) {
            data.truncate(wanted);
        }
        Ok(Some(Bytes::from(data)))
    }

    // The bytes of a blob from `start` to `end`. It fails unless one of `sources`
    // serves the first piece, and reads the others as the body is sent.
    pub async fn open(
        mut self,
        sources: Vec<NodeId>,
        digest: ContentDigest,
        start: u64,
        end: u64,
    ) -> Result<Body> {
        let first = self.piece(&sources, &digest, start, end).await?;
        let pieces = stream::try_unfold(
            (self, start, first),
            move |(mut transfer, offset, ready)| {
                let (sources, digest) = (sources.clone(), digest.clone());
                async move {
                    let piece = match ready {
                        Some(piece) => Some(piece),
                        None => transfer.piece(&sources, &digest, offset, end).await?,
                    };
                    Ok::<_, Error>(piece.map(|piece| {
                        let next = offset + len_u64(piece.len());
                        (piece, (transfer, next, None))
                    }))
                }
            },
        );
        Ok(Body::from_stream(pieces))
    }
}

#[cfg(test)]
mod tests;
