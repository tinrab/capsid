// The blobs of buckets on the workers that hold them. A writer or a reader,
// a worker's guest gateway or a controller's API, sends each step to a
// holder over a connection between members; a holder copies a blob it is
// to hold from another one. Each worker copies what the leader's routes ask
// of it, and sweeps the blobs the leader no longer names for it.

use std::{
    collections::BTreeSet,
    sync::{Arc, OnceLock},
    time::Duration,
};

use capsid_artifact::blob::{self, Blobs};
use capsid_attachment::Failure;
use capsid_client::Stream;
use capsid_cluster_protocol::{BLOB_ALPN, CHUNK_BYTES, Call, Route};
use capsid_core::{ErrorReport as _, diagnostic, len_u64, throttle::Every, units::MIB};
use capsid_error::{Error, Result};
use capsid_guest_gateway::blobs::{self, BlobReply, BlobStep, HolderRequest, Holders, Stepping};
use capsid_host::{ServiceTask, StateRoot};
use capsid_membership::{MemberLink, load_membership};
use capsid_model::{
    NodeId, ProjectId,
    bucket::{BlobCopy, HeldBlob, Piece},
    cluster::{Role, WorkerSession},
};
use capsid_protocol::{ContentDigest, reason};
use capsid_worker_journal::WorkerJournal;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    sync::watch,
    task, time,
};
use tokio_rustls::server;

use crate::private_services::{self, RouteTable};

// A piece in base64 inside JSON, with room to spare.
const MAX_MESSAGE_BYTES: u64 = 4 * MIB;

// How long a connection may wait between steps.
const IDLE_TIMEOUT: Duration = Duration::from_mins(1);

// How long a hold copies before it answers, so a spread asks again.
const SLICE: Duration = Duration::from_secs(5);

// How long a step on another worker may take, a hold's slice among it.
const STEP_TIMEOUT: Duration = Duration::from_secs(30);

// How often a worker looks for copies to make.
const INTERVAL: Duration = Duration::from_secs(2);

const SWEEP_INTERVAL: Duration = Duration::from_hours(1);

// The most blobs one call asks the leader about.
const MAX_ASKED: usize = 1_000;

#[derive(Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum Answer {
    Done { reply: BlobReply },

    Failed { failure: Failure },
}

// The blobs a worker copied, and those it asks whether to keep.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BlobsRequest {
    pub session: WorkerSession,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copied: Vec<HeldBlob>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub asked: Vec<HeldBlob>,
}

impl Call for BlobsRequest {
    // Whether the worker keeps each blob it asked about.
    type Reply = Vec<bool>;

    fn route(&self) -> Route {
        Route::Blobs
    }
}

async fn write_message(stream: &mut (impl AsyncWrite + Unpin), message: &[u8]) -> Result<()> {
    stream.write_u64(len_u64(message.len())).await?;
    stream.write_all(message).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_message(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let length = stream.read_u64().await?;
    if length > MAX_MESSAGE_BYTES {
        return Err(Error::invalid(format!(
            "a blob step holds at most {MAX_MESSAGE_BYTES} bytes, not {length}"
        )));
    }

    let mut message = vec![0; usize::try_from(length)?];
    stream.read_exact(&mut message).await?;
    Ok(message)
}

async fn blocking<T: Send + 'static>(
    root: &StateRoot,
    project: ProjectId,
    operation: impl FnOnce(&Blobs) -> Result<T> + Send + 'static,
) -> Result<T> {
    let blobs = Blobs::of(root, project);
    task::spawn_blocking(move || operation(&blobs)).await?
}

// The way to the holders of blobs from this host: its own blobs directly,
// and another worker's over a connection to it.
#[derive(Clone)]
pub(crate) struct BlobHolders {
    root: StateRoot,

    node: Arc<OnceLock<NodeId>>,
}

impl BlobHolders {
    pub(crate) fn new(root: StateRoot) -> Self {
        Self {
            root,
            node: Arc::default(),
        }
    }

    // This host's node, which holds blobs itself before a cluster exists.
    fn here(&self) -> Result<NodeId> {
        if let Some(node) = self.node.get() {
            return Ok(*node);
        }

        let node = WorkerJournal::open(&self.root.worker_db())?.node_id()?;
        Ok(*self.node.get_or_init(|| node))
    }

    async fn remote(&self, holder: NodeId, request: &HolderRequest) -> Result<BlobReply> {
        // A controller started without a worker has no way to other holders.
        load_membership(&self.root, Role::Worker).map_err(|error| {
            Error::unsupported(
                "this controller runs no worker, through which it reaches the holders of bucket objects; send bucket requests to a controller that runs one",
            )
            .with_source(error)
        })?;
        let mut stream = private_services::connect_peer(&self.root, holder, BLOB_ALPN).await?;
        let message = serde_json::to_vec(request)?;
        let reply = capsid_host::with_deadline(STEP_TIMEOUT, "blob step", async {
            write_message(&mut stream, &message).await?;
            read_message(&mut stream).await
        })
        .await??;
        match serde_json::from_slice(&reply)? {
            Answer::Done { reply } => Ok(reply),
            Answer::Failed { failure } => Err(failure.error()),
        }
    }
}

impl Holders for BlobHolders {
    fn step(&self, holder: NodeId, request: HolderRequest) -> Stepping<'_> {
        Box::pin(async move {
            if self.here()? == holder {
                return serve(self, request).await;
            }

            self.remote(holder, &request).await
        })
    }
}

// Copies a blob from `from` until it is here or `slice` passes, and answers
// whether it is here.
async fn copy_from(
    holders: &BlobHolders,
    project: ProjectId,
    digest: &ContentDigest,
    bytes: u64,
    from: NodeId,
    slice: Option<Duration>,
) -> Result<bool> {
    let root = &holders.root;
    let until = slice.map(|slice| time::Instant::now() + slice);
    let mut offset = {
        let digest = digest.clone();
        blocking(root, project, move |blobs| blobs.held(&digest, bytes)).await?
    };
    loop {
        if offset >= bytes && Blobs::of(root, project).holds(digest) {
            return Ok(true);
        }

        if until.is_some_and(|until| time::Instant::now() >= until) {
            return Ok(false);
        }

        let data = if offset < bytes {
            let request = HolderRequest {
                project,
                most: bytes,
                step: BlobStep::Read {
                    digest: digest.clone(),
                    offset,
                },
            };
            let BlobReply::Data(data) = holders.step(from, request).await? else {
                return Err(blobs::unexpected());
            };
            if data.is_empty() {
                return Err(Error::invalid(format!(
                    "blob {digest} on worker {from} is shorter than its objects say"
                )));
            }
            data
        } else {
            Vec::new()
        };
        let piece = Piece {
            digest: digest.clone(),
            bytes,
            offset,
        };
        offset = blocking(root, project, move |blobs| blobs.receive(&piece, &data)).await?;
    }
}

// Runs one step on this host's blobs.
async fn serve(holders: &BlobHolders, request: HolderRequest) -> Result<BlobReply> {
    let HolderRequest {
        project,
        most,
        step,
    } = request;
    let root = &holders.root;
    match step {
        BlobStep::Append {
            upload,
            offset,
            data,
        } => blocking(root, project, move |blobs| {
            blobs.append(upload, offset, &data, most)
        })
        .await
        .map(BlobReply::Held),
        BlobStep::Finish { upload } => {
            let (digest, bytes) =
                blocking(root, project, move |blobs| blobs.finish(upload)).await?;
            Ok(BlobReply::Blob { digest, bytes })
        }
        BlobStep::Join { upload, parts } => {
            let (digest, bytes) =
                blocking(root, project, move |blobs| blobs.join(upload, &parts, most)).await?;
            Ok(BlobReply::Blob { digest, bytes })
        }
        BlobStep::Discard { upload } => {
            blocking(root, project, move |blobs| blobs.discard(upload)).await?;
            Ok(BlobReply::Done)
        }
        BlobStep::Receive {
            digest,
            bytes,
            offset,
            data,
        } => blocking(root, project, move |blobs| {
            let piece = Piece {
                digest: digest.clone(),
                bytes,
                offset,
            };
            let held = blobs.receive(&piece, &data)?;
            // A write that reuses a blob keeps it from the sweep.
            if held >= bytes {
                blobs.touch(&digest)?;
            }
            Ok(held)
        })
        .await
        .map(BlobReply::Held),
        BlobStep::Hold {
            digest,
            bytes,
            from,
        } => {
            let touched = {
                let digest = digest.clone();
                blocking(root, project, move |blobs| blobs.touch(&digest)).await?
            };
            let held =
                touched || copy_from(holders, project, &digest, bytes, from, Some(SLICE)).await?;
            Ok(BlobReply::Holding(held))
        }
        BlobStep::Read { digest, offset } => blocking(root, project, move |blobs| {
            blobs.read(&digest, offset, CHUNK_BYTES)
        })
        .await
        .map(BlobReply::Data),
    }
}

// Serves the steps of one member, a worker or a controller's own worker,
// until it closes the connection or stays idle.
pub(crate) async fn incoming<T>(root: StateRoot, mut stream: server::TlsStream<T>) -> Result<()>
where
    T: Stream + 'static,
{
    private_services::peer_worker(&root, &stream, "a blob step")?;
    let holders = BlobHolders::new(root);
    loop {
        let Ok(Ok(message)) = time::timeout(IDLE_TIMEOUT, read_message(&mut stream)).await else {
            return Ok(());
        };
        let request: HolderRequest = serde_json::from_slice(&message)?;
        let answer = match serve(&holders, request).await {
            Ok(reply) => Answer::Done { reply },
            Err(error) => Answer::Failed {
                failure: Failure {
                    category: error.category(),
                    message: reason::of(&error),
                },
            },
        };
        write_message(&mut stream, &serde_json::to_vec(&answer)?).await?;
    }
}

// Makes the copies that this worker's routes ask for and sweeps the blobs
// that the leader no longer names for it.
pub(crate) struct Keeper {
    holders: BlobHolders,

    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,
}

impl Keeper {
    pub(crate) fn new(
        root: StateRoot,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        Self {
            holders: BlobHolders::new(root),
            link,
            session,
        }
    }

    pub(crate) fn start(self) -> ServiceTask<Error> {
        ServiceTask::spawn("blobs of buckets", move |stop| async move {
            tokio::select! {
                () = stop.cancelled() => {}
                () = self.run() => {}
            }
            Ok(())
        })
    }

    async fn run(self) {
        let mut swept = Every::new(SWEEP_INTERVAL);
        let mut last = None;
        loop {
            let sweep = swept.due();
            let error = self
                .pass(sweep)
                .await
                .err()
                .map(|error| error.report().to_string());
            if error.is_some() && error != last {
                diagnostic::warning!("blobs of buckets: {}", error.as_deref().unwrap_or_default());
            }

            last = error;
            time::sleep(INTERVAL).await;
        }
    }

    async fn pass(&self, sweep: bool) -> Result<()> {
        let Some(session) = *self.session.borrow() else {
            return Ok(());
        };
        let root = self.holders.root.clone();
        let copies = task::spawn_blocking(move || {
            Ok::<_, Error>(RouteTable::load(&root)?.map(|table| table.routes.blob_copies))
        })
        .await??
        .unwrap_or_default();
        // A copy that fails leaves the others to go on, and the pass reports
        // the first failure once it has told the leader of those it made.
        let mut copied = Vec::new();
        let mut failure = None;
        for wanted in &copies {
            match self.copy(wanted).await {
                Ok(true) => copied.push(HeldBlob {
                    project: wanted.project,
                    digest: wanted.digest.clone(),
                }),
                Ok(false) => {}
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }

        if !copied.is_empty() {
            self.link
                .call(&BlobsRequest {
                    session,
                    copied,
                    asked: Vec::new(),
                })
                .await?;
        }

        if sweep {
            self.sweep(session).await?;
        }
        failure.map_or(Ok(()), Err)
    }

    // Copies a blob from the first of its sources that has it.
    async fn copy(&self, wanted: &BlobCopy) -> Result<bool> {
        let mut failure = None;
        for source in &wanted.sources {
            match copy_from(
                &self.holders,
                wanted.project,
                &wanted.digest,
                wanted.bytes,
                *source,
                None,
            )
            .await
            {
                Ok(held) => return Ok(held),
                Err(error) => failure = Some(error),
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(false),
        }
    }

    async fn sweep(&self, session: WorkerSession) -> Result<()> {
        let root = self.holders.root.clone();
        let stale = task::spawn_blocking(move || blob::stale(&root, blob::SWEEP_GRACE)).await??;
        let mut dropped = BTreeSet::new();
        for batch in stale.chunks(MAX_ASKED) {
            let kept = self
                .link
                .call(&BlobsRequest {
                    session,
                    copied: Vec::new(),
                    asked: batch.to_vec(),
                })
                .await?;
            for (blob, kept) in batch.iter().zip(kept) {
                if !kept {
                    dropped.insert(blob.clone());
                }
            }
        }

        let root = self.holders.root.clone();
        task::spawn_blocking(move || blob::sweep(&root, &dropped, blob::SWEEP_GRACE)).await??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::UploadId;

    use super::*;

    async fn step(holders: &BlobHolders, most: u64, step: BlobStep) -> Result<BlobReply> {
        let request = HolderRequest {
            project: ProjectId::DEFAULT,
            most,
            step,
        };
        Ok(serve(holders, request).await?)
    }

    #[tokio::test]
    async fn test_a_holder_takes_uploads_and_pieces_and_serves_reads() -> Result {
        let directory = tempfile::tempdir()?;
        let holders = BlobHolders::new(StateRoot::new(directory.path()));
        let upload = UploadId::new();
        let append = BlobStep::Append {
            upload,
            offset: 0,
            data: b"one".to_vec(),
        };
        assert!(matches!(
            step(&holders, 10, append).await?,
            BlobReply::Held(3)
        ));
        let BlobReply::Blob { digest, bytes } =
            step(&holders, 10, BlobStep::Finish { upload }).await?
        else {
            return Err("expected a blob".into());
        };
        assert_eq!((digest.clone(), bytes), (ContentDigest::of(b"one"), 3));

        // A piece under a known digest, then a join of both blobs.
        let two = ContentDigest::of(b"two");
        let receive = |offset, data: &[u8]| BlobStep::Receive {
            digest: two.clone(),
            bytes: 3,
            offset,
            data: data.to_vec(),
        };
        assert!(matches!(
            step(&holders, 0, receive(0, b"")).await?,
            BlobReply::Held(0)
        ));
        assert!(matches!(
            step(&holders, 0, receive(0, b"tw")).await?,
            BlobReply::Held(2)
        ));
        assert!(matches!(
            step(&holders, 0, receive(2, b"o")).await?,
            BlobReply::Held(3)
        ));
        let join = BlobStep::Join {
            upload: UploadId::new(),
            parts: vec![digest, two],
        };
        let BlobReply::Blob { digest, bytes } = step(&holders, 10, join).await? else {
            return Err("expected a blob".into());
        };
        assert_eq!(bytes, 6);
        let read = BlobStep::Read { digest, offset: 2 };
        let BlobReply::Data(data) = step(&holders, 0, read).await? else {
            return Err("expected data".into());
        };
        assert_eq!(data, b"etwo");

        // An upload past the most an object holds is refused.
        let large = BlobStep::Append {
            upload: UploadId::new(),
            offset: 0,
            data: vec![0; 11],
        };
        assert!(step(&holders, 10, large).await.is_err());
        Ok(())
    }
}
