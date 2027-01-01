// The blobs of buckets on the workers that hold them. A writer or a reader,
// a worker's guest gateway or a controller's API, sends each step to a
// holder over a connection between members; a holder copies a blob it is
// to hold from another one. Each worker copies what the leader's routes ask
// of it, sweeps the blobs the leader no longer names for it, and over a month
// compares its copies with their digests.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use capsid_artifact::blob::{self, Blobs};
use capsid_client::Stream;
use capsid_cluster_protocol::{CHUNK_BYTES, Call, Route, WorkerProtocol};
use capsid_core::{
    ErrorReport as _,
    diagnostic::{self, Level, Repeated},
    sync::lock,
    throttle::Every,
    units::{HOUR_MS, MIB},
};
use capsid_error::{Error, Result};
use capsid_guest_gateway::blobs::{
    BlobGrant, BlobReply, BlobStep, HolderRequest, Holders, Stepping,
};
use capsid_host::{ServiceTask, StateRoot};
use capsid_identity::{Info, Voucher};
use capsid_membership::{MemberLink, load_membership};
use capsid_model::{
    NodeId, ProjectId,
    bucket::{BlobCopy, CHECK_HOURS, HeldBlob, Piece},
    cluster::{Role, WorkerSession},
    time::UnixMillis,
};
use capsid_worker_journal::WorkerJournal;
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task, time};
use tokio_rustls::server::TlsStream;

use crate::{
    ingress_server::Ends,
    peer_connections::{self, PeerConnections, SHORT_ANSWER_BYTES},
    private_services::RouteTable,
    vouchers,
};

// A piece in base64 inside JSON, with room to spare.
const MAX_MESSAGE_BYTES: u64 = 4 * MIB;

// How long a hold copies before it answers, so a spread asks again.
const HOLD_TIMEOUT: Duration = Duration::from_secs(5);

// How long a step on another worker may take, `HOLD_TIMEOUT` among it.
const STEP_TIMEOUT: Duration = Duration::from_secs(30);

// How often a worker looks for copies to make.
const COPY_INTERVAL: Duration = Duration::from_secs(2);

const SWEEP_INTERVAL: Duration = Duration::from_hours(1);

// How often a worker looks whether another hour's share of its copies is due.
const CHECK_INTERVAL: Duration = Duration::from_mins(1);

// The most blobs one call asks the leader about.
const MAX_ASKED: usize = 1_000;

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

// Asks which copies a worker should have, of the share that it checks in one
// hour, a page after `after`.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CheckRequest {
    pub session: WorkerSession,

    pub share: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<HeldBlob>,
}

impl Call for CheckRequest {
    type Reply = Vec<HeldBlob>;

    fn route(&self) -> Route {
        Route::BlobChecks
    }
}

// The copies that a worker found missing or damaged.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LostRequest {
    pub session: WorkerSession,

    pub lost: Vec<HeldBlob>,
}

impl Call for LostRequest {
    // Whether another worker holds each blob.
    type Reply = Vec<bool>;

    fn route(&self) -> Route {
        Route::LostBlobs
    }
}

async fn blocking<T: Send + 'static>(
    root: &StateRoot,
    project: ProjectId,
    operation: impl FnOnce(&Blobs) -> Result<T> + Send + 'static,
) -> Result<T> {
    let blobs = Blobs::of(root, project);
    task::spawn_blocking(move || operation(&blobs)).await?
}

// The way to the holders of blobs from this host: its own blobs and those of the
// workers in this process directly, and another worker's over a connection to it.
#[derive(Clone)]
pub(crate) struct BlobHolders {
    root: StateRoot,

    node: Arc<OnceLock<NodeId>>,

    in_process: Arc<Mutex<BTreeMap<NodeId, StateRoot>>>,

    others: PeerConnections,
}

impl BlobHolders {
    pub(crate) fn new(root: StateRoot) -> Self {
        let others = PeerConnections::new(root.clone(), WorkerProtocol::Blob, MAX_MESSAGE_BYTES);
        Self {
            root,
            node: Arc::default(),
            in_process: Arc::default(),
            others,
        }
    }

    pub(crate) fn add_in_process(&self, node: NodeId, root: StateRoot) {
        lock(&self.in_process).insert(node, root);
    }

    // This host's node, which holds blobs itself before a cluster exists.
    fn here(&self) -> Result<NodeId> {
        if let Some(node) = self.node.get() {
            return Ok(*node);
        }

        let node = WorkerJournal::open(&self.root.worker_db())?.node_id()?;
        Ok(*self.node.get_or_init(|| node))
    }

    // Where the blobs of `holder` are, if this process has them.
    fn local(&self, holder: NodeId) -> Result<Option<StateRoot>> {
        if let Some(root) = lock(&self.in_process).get(&holder) {
            return Ok(Some(root.clone()));
        }

        Ok((self.here()? == holder).then(|| self.root.clone()))
    }

    async fn remote(&self, holder: NodeId, request: &HolderRequest) -> Result<BlobReply> {
        // A controller started without a worker has no way to other holders.
        load_membership(&self.root, Role::Worker).map_err(|error| {
            Error::unsupported(
                "this controller runs no worker, through which it reaches the holders of bucket objects; send bucket requests to a controller that runs one",
            )
            .with_source(error)
        })?;
        let expected = match request.step {
            BlobStep::Read { .. } => MAX_MESSAGE_BYTES,
            _ => SHORT_ANSWER_BYTES,
        };
        let reply = self
            .others
            .call(holder, serde_json::to_vec(request)?, expected, STEP_TIMEOUT)
            .await?;
        Ok(serde_json::from_slice(&reply)?)
    }
}

impl Holders for BlobHolders {
    fn step(&self, holder: NodeId, request: HolderRequest) -> Stepping<'_> {
        Box::pin(async move {
            match self.local(holder)? {
                Some(root) => serve(self, &root, request).await,
                None => self.remote(holder, &request).await,
            }
        })
    }
}

// A copy that the leader asks a worker to make, with the voucher that its
// holders want to see.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CopyOrder {
    pub blob: BlobCopy,

    pub voucher: Voucher,
}

// Copies a blob from `from` into `root` until it is there or `slice` passes, and
// answers whether it is there.
async fn copy_from(
    holders: &BlobHolders,
    root: &StateRoot,
    HeldBlob { project, digest }: &HeldBlob,
    bytes: u64,
    from: NodeId,
    voucher: Option<&Voucher>,
    slice: Option<Duration>,
) -> Result<bool> {
    let project = *project;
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
                voucher: voucher.cloned(),
            };
            let BlobReply::Data(data) = holders.step(from, request).await? else {
                return Err(Error::unexpected_reply(format_args!(
                    "worker {from}, which holds the blob,"
                )));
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

// Runs one step on the blobs in `root`.
async fn serve(
    holders: &BlobHolders,
    root: &StateRoot,
    request: HolderRequest,
) -> Result<BlobReply> {
    let HolderRequest {
        project,
        most,
        step,
        voucher,
    } = request;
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
            let blob = HeldBlob { project, digest };
            let held = touched
                || copy_from(
                    holders,
                    root,
                    &blob,
                    bytes,
                    from,
                    voucher.as_ref(),
                    Some(HOLD_TIMEOUT),
                )
                .await?;
            Ok(BlobReply::Holding(held))
        }
        BlobStep::Read { digest, offset } => blocking(root, project, move |blobs| {
            blobs.read(&digest, offset, CHUNK_BYTES)
        })
        .await
        .map(BlobReply::Data),
    }
}

// Refuses a step that the leader didn't vouch for to worker `from`.
fn check(root: &StateRoot, cluster: &Info, from: NodeId, request: &HolderRequest) -> Result<()> {
    let voucher = request
        .voucher
        .as_ref()
        .ok_or_else(|| Error::denied("a step on another worker's blobs needs a voucher"))?;
    vouchers::open::<BlobGrant>(root, cluster, voucher, Some(from))?.check(request)
}

// Serves the steps of one member, a worker or a controller's own worker.
pub(crate) async fn incoming<T>(
    cluster: Info,
    Ends { from, .. }: Ends,
    holders: BlobHolders,
    stream: TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    peer_connections::serve(stream, MAX_MESSAGE_BYTES, move |message| {
        let (cluster, holders) = (cluster.clone(), holders.clone());
        async move {
            let request: HolderRequest = serde_json::from_slice(&message)?;
            let request = {
                let root = holders.root.clone();
                task::spawn_blocking(move || {
                    check(&root, &cluster, from, &request)?;
                    Ok::<_, Error>(request)
                })
                .await??
            };
            let reply = serve(&holders, &holders.root, request).await?;
            Ok(serde_json::to_vec(&reply)?)
        }
    })
    .await
}

// Makes the copies that this worker's routes ask for, sweeps the blobs that
// the leader no longer names for it, and checks the others.
pub(crate) struct Keeper {
    holders: BlobHolders,

    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,
}

impl Keeper {
    pub(crate) fn new(
        holders: BlobHolders,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        Self {
            holders,
            link,
            session,
        }
    }

    pub(crate) fn start(self) -> ServiceTask<Error> {
        ServiceTask::spawn("blobs of buckets", move |stop| async move {
            tokio::select! {
                () = stop.cancelled() => {}
                ((), ()) = async { tokio::join!(self.keep(), self.check()) } => {}
            }
            Ok(())
        })
    }

    // Reads each of this worker's copies once in `CHECK_HOURS`, an hour's share
    // at a time. Hours that went by without a check are made up for, except
    // those before the worker started.
    async fn check(&self) {
        let mut checked: Option<u64> = None;
        let mut failures = Repeated::at(Level::Warning);
        loop {
            let hour = UnixMillis::now().as_ms() / HOUR_MS;
            let first = checked.map_or(hour, |last| {
                (last + 1).max((hour + 1).saturating_sub(CHECK_HOURS.into()))
            });
            let mut failure = None;
            for hour in first..=hour {
                match self.check_share(hour).await {
                    Ok(true) => checked = Some(hour),
                    Ok(false) => break,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }

            failures.update(
                "checks of bucket objects",
                failure.map(|error| error.report().to_string()),
            );
            time::sleep(CHECK_INTERVAL).await;
        }
    }

    // `false` while the worker has no session with the leader.
    async fn check_share(&self, hour: u64) -> Result<bool> {
        let share = u32::try_from(hour % u64::from(CHECK_HOURS))?;
        let mut after = None;
        loop {
            let Some(session) = *self.session.borrow() else {
                return Ok(false);
            };
            let page = self
                .link
                .call(&CheckRequest {
                    session,
                    share,
                    after,
                })
                .await?;
            let mut lost = Vec::new();
            for blob in &page {
                let digest = blob.digest.clone();
                let intact = blocking(&self.holders.root, blob.project, move |blobs| {
                    blobs.check(&digest)
                })
                .await?;
                if !intact {
                    lost.push(blob.clone());
                }
            }

            if !lost.is_empty() {
                self.report_lost(session, lost).await?;
            }

            after = page.last().cloned();
            if after.is_none() {
                return Ok(true);
            }
        }
    }

    // What is left of a damaged copy stays only if no other worker has one.
    async fn report_lost(&self, session: WorkerSession, lost: Vec<HeldBlob>) -> Result<()> {
        let request = LostRequest { session, lost };
        let elsewhere = self.link.call(&request).await?;
        for (HeldBlob { project, digest }, elsewhere) in request.lost.into_iter().zip(elsewhere) {
            if elsewhere {
                diagnostic::warning!(
                    "the copy of blob {digest} of project {project} was missing or damaged; it is copied again from another worker"
                );
                blocking(&self.holders.root, project, move |blobs| {
                    blobs.discard_damaged(&digest)
                })
                .await?;
            } else {
                diagnostic::error!(
                    "no worker has an intact copy of blob {digest} of project {project} any more"
                );
            }
        }
        Ok(())
    }

    async fn keep(&self) {
        let mut swept = Every::new(SWEEP_INTERVAL);
        let mut failures = Repeated::at(Level::Warning);
        loop {
            let sweep = swept.due();
            let failure = self.pass(sweep).await.err();
            failures.update(
                "blobs of buckets",
                failure.map(|error| error.report().to_string()),
            );
            time::sleep(COPY_INTERVAL).await;
        }
    }

    async fn pass(&self, sweep: bool) -> Result<()> {
        let Some(session) = *self.session.borrow() else {
            return Ok(());
        };
        let root = self.holders.root.clone();
        let copies = task::spawn_blocking(move || {
            Ok::<_, Error>(RouteTable::load(&root)?.map(|table| table.blob_copies))
        })
        .await??
        .unwrap_or_default();
        // A copy that fails leaves the others to go on, and the pass reports
        // the first failure once it has told the leader of those it made.
        let mut copied = Vec::new();
        let mut failure = None;
        for wanted in &copies {
            match self.copy(wanted).await {
                Ok(held) => copied.extend(held),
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

    // Copies a blob from the first of its sources that has it, and returns the
    // blob once it is here.
    async fn copy(&self, CopyOrder { blob, voucher }: &CopyOrder) -> Result<Option<HeldBlob>> {
        let copy = HeldBlob {
            project: blob.project,
            digest: blob.digest.clone(),
        };
        let mut failure = None;
        for source in &blob.sources {
            match copy_from(
                &self.holders,
                &self.holders.root,
                &copy,
                blob.bytes,
                *source,
                Some(voucher),
                None,
            )
            .await
            {
                Ok(held) => return Ok(held.then_some(copy)),
                Err(error) => failure = Some(error),
            }
        }
        failure.map_or(Ok(None), Err)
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
mod tests;
