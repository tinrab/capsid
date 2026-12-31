mod chunks;

use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Instant};

use capsid_attachment::{
    self as attachment, Access, Broker, Destination, direct,
    workspace::{self, Phase, Source},
};
use capsid_cluster_protocol::{Call, Route};
use capsid_cluster_registry::{Moment, Registry, Worker, check_edge};
use capsid_controller::{Context, Request};
use capsid_dataset::{Key, Output};
use capsid_egress::lease::Answer;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{self as guest, GuestCall, GuestReply, calls::InSession};
use capsid_host::secret::Keyring;
use capsid_identity::PeerDigest;
use capsid_model::{
    AttemptId, BackupId, CheckpointId, FaultId, InstanceId, LedgerId, NodeId, ProjectId, Validate,
    VolumeId,
    bucket::HeldBlob,
    cluster::{Role, WorkerSession},
    dataset::{Manifest, Missing},
    durable::{Activity, KeyAlarm, Settled, ShardReport},
    edge::{Traffic, passes::Entered},
    execution::{Command, Inventory, Observation, Receipt},
    image::Image,
    ledger::{LedgerReport, ShardPage, ShardSettled, ShardStopped},
    load::{Calls, PreparedImage, Shortage, Usage},
    private_network::Network,
    time::UnixMillis,
    volume::{
        self,
        backup::Content,
        remote::{self, Snapshot},
    },
};
use capsid_placement::node::Capability;
use capsid_protocol::{ContentDigest, reason};
use capsid_proxy::routes::{self as proxy_routes, Close, Released, RoutePoll};
use capsid_transfer::{Part, Step};
use capsid_workspace_host::data;
use serde::{Deserialize, Serialize};

pub(crate) use chunks::{ArtifactSource, UploadTarget};

use crate::{
    blobs::{BlobsRequest, CheckRequest, LostRequest},
    edge::{
        Share,
        api::EdgeApiRequest,
        calls::{self, Decision, RouteCallRequest},
        passes::EnterRequest,
    },
    egress_authority::{self, EgressCall},
    ledgers::{FloorRequest, KeyRequest, ShardsRequest},
    log_export::{self, LogSinks, LogSinksRequest},
    private_services::RouteTable,
    published_ports::Openers,
    workspaces::{self, WorkspaceDataRequest},
};

// Asks for what the worker doesn't have yet. The leader holds the poll until
// there is something.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkerPoll {
    pub session: WorkerSession,

    // The last command the worker accepted.
    pub receipt: Option<Receipt>,

    // What the worker has, once the leader asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory: Option<Inventory>,

    // Digests of what the worker holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<ContentDigest>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_networks: Option<ContentDigest>,

    // The GPUs that the worker knows to be out of service, and why.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub withdrawn_gpus: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_routes: Option<ContentDigest>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge: Option<ContentDigest>,

    // The ledgers that the worker follows, with the version it has of each.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ledgers: BTreeMap<LedgerId, u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Polled {
    pub session: WorkerSession,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<Command>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<Snapshot>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_networks: Option<Vec<Network>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawn_gpus: Option<BTreeMap<String, String>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_routes: Option<RouteTable>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge: Option<Share>,

    // The ledgers that the worker is to follow, with the newest version of each,
    // up to which it asks for their shards.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledgers: Option<BTreeMap<LedgerId, u64>>,

    // Why the worker keeps the routes, or the share of the edge, that it has.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,

    // Instances the worker runs that a restored controller never made.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub strays: Vec<InstanceId>,

    // Asks for the worker's inventory, after a restore: the reply has nothing else.
    // It says which of these instances the worker removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unadopted: Option<Vec<InstanceId>>,
}

impl Polled {
    fn empty(session: WorkerSession) -> Self {
        Self {
            session,
            commands: Vec::new(),
            volumes: None,
            private_networks: None,
            withdrawn_gpus: None,
            private_routes: None,
            edge: None,
            ledgers: None,
            errors: Vec::new(),
            strays: Vec::new(),
            unadopted: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.commands.is_empty()
            && self.volumes.is_none()
            && self.private_networks.is_none()
            && self.withdrawn_gpus.is_none()
            && self.private_routes.is_none()
            && self.edge.is_none()
            && self.ledgers.is_none()
            && self.strays.is_empty()
            && self.unadopted.is_none()
    }
}

// An answer, and whether a change of routes may put something in it.
pub(crate) struct Held {
    pub polled: Polled,

    pub routed: bool,
}

// What changed on the worker, sent as soon as it does.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkerReport {
    pub session: WorkerSession,

    // Observations may follow a command whose receipt no poll has carried yet.
    pub receipt: Option<Receipt>,

    pub changes: Changes,
}

#[derive(Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Changes {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observations: Vec<Observation>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<remote::Report>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub volume_usage: BTreeMap<VolumeId, volume::Usage>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calls: Option<Calls>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<BTreeMap<AttemptId, Usage>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shortage: Option<Shortage>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traffic: Option<Traffic>,

    // Shards that the worker claimed and copied to their new replicas.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shards_settled: Vec<Settled>,

    // The durable sandboxes here that requests reached since the last report.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub durables: Vec<Activity>,

    // The alarms that the storage of durable sandboxes here now holds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alarms: Vec<KeyAlarm>,

    // What the durable shards here hold and did since the last report taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<ShardReport>,

    // Shards of ledgers whose new sequencer here aligned their replicas.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers_settled: Vec<ShardSettled>,

    // Those whose sequencer here doesn't start, since entries are missing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers_stopped: Vec<ShardStopped>,

    // Where those sequenced here stand, as far as it changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledgers: Option<LedgerReport>,

    // How often faults took effect here, for those where that changed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub faults: BTreeMap<FaultId, u64>,

    // The running sandboxes here that may sleep, with when each was last busy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub busy: Option<BTreeMap<AttemptId, Option<UnixMillis>>>,

    // What became of the images that the worker is to get ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub images: Option<Vec<PreparedImage>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reported {
    pub session: WorkerSession,

    pub acknowledged: Vec<ObservationAck>,

    // Observations the controller refused, which don't hold up the others.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused: Vec<Refusal>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObservationAck {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub sequence: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Refusal {
    pub instance: InstanceId,

    pub reason: String,
}

// Asks for an image that something on the worker starts from.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImageRequest {
    pub session: WorkerSession,

    pub image: ContentDigest,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Artifact {
    Image(ImageChunk),
    Bundle(BundleChunk),
    Dataset(DatasetChunk),
    Checkpoint(CheckpointChunk),
    Volume(VolumeChunk),
    Backup(BackupChunk),
}

// A piece of the backup that a worker's new volume is filled from: of its
// manifest, or of a file.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupChunk {
    pub session: WorkerSession,

    pub volume: VolumeId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<ContentDigest>,

    pub offset: u64,
}

// A piece of the data of the volume that a worker's new allocation imports.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VolumeChunk {
    pub session: WorkerSession,

    // The worker's new allocation, whose source the chunk comes from.
    pub volume: VolumeId,

    pub part: Part,

    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CheckpointChunk {
    pub session: WorkerSession,

    pub checkpoint: CheckpointId,

    pub part: Part,

    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Upload {
    pub session: WorkerSession,

    pub subject: Subject,

    pub step: Step,
}

// What a step of an upload needs from the controller's records: where it goes
// and, once the files are complete, their record as finished.
pub(crate) struct UploadCheck {
    pub session: WorkerSession,

    pub subject: Subject,

    pub progress: Progress,
}

pub(crate) enum Progress {
    Receiving,
    Complete,
}

// What a worker uploads: a checkpoint the controllers asked to export, or a
// volume that it moves. Of a copy it made of a checkpoint it only says
// that it is whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Subject {
    Checkpoint { id: CheckpointId },
    Volume { id: VolumeId },
    Copy { id: CheckpointId },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BundleChunk {
    pub session: WorkerSession,

    pub instance: InstanceId,

    pub bundle: ContentDigest,

    pub offset: u64,
}

// A piece of a version that an instance reads: of its manifest, or of a file.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DatasetChunk {
    pub session: WorkerSession,

    pub instance: InstanceId,

    pub version: Key,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<ContentDigest>,

    pub offset: u64,
}

// A step in sending a backup of a volume. The reply is what the controller still
// lacks of the files that the step names.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupUpload {
    pub session: WorkerSession,

    pub backup: BackupId,

    pub step: BackupStep,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum BackupStep {
    Ask {
        files: Vec<Missing>,
    },
    Piece {
        file: Missing,
        #[serde(with = "capsid_core::encoding")]
        data: Vec<u8>,
    },
    // Every piece was sent, and the manifest that lists them as another.
    Finish {
        manifest: ContentDigest,
    },
    Fail {
        reason: String,
    },
}

// Checks that the worker takes the backup, and records how it went. The reply
// is the project whose files it is stored with, unless it is complete already.
pub(crate) struct BackupCheck {
    pub session: WorkerSession,

    pub backup: BackupId,

    pub step: BackupChecked,
}

pub(crate) enum BackupChecked {
    Receiving,
    Finished(Content),
    Failed { reason: String },
}

// A step in sending a new version that an instance wrote.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DatasetUpload {
    pub session: WorkerSession,

    pub output: Output,

    pub step: DatasetStep,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum DatasetStep {
    Piece {
        file: Missing,
        #[serde(with = "capsid_core::encoding")]
        data: Vec<u8>,
    },
    Publish,
}

// Checks that the instance writes the dataset and, with the files of the new
// version, records it. The reply is the most that the project may have here.
pub(crate) struct DatasetCheck {
    pub session: WorkerSession,

    pub output: Output,

    pub step: DatasetChecked,
}

pub(crate) enum DatasetChecked {
    Piece(Missing),
    Start,
    Publish(Manifest),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImageChunk {
    pub session: WorkerSession,

    pub image: ContentDigest,

    pub blob: ContentDigest,

    pub offset: u64,
}

pub(crate) struct Caller {
    pub peer: PeerDigest,

    pub epoch: NonZeroU64,
}

// A call a worker makes on the cluster listener, answered inside the controller actor.
pub(crate) trait WorkerCall: Send + 'static {
    type Reply: Send + 'static;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<Self::Reply>;
}

pub(crate) struct WorkerRequest<C> {
    pub caller: Caller,

    pub call: C,
}

impl<C: WorkerCall> Request for WorkerRequest<C> {
    type Reply = C::Reply;

    fn run(self, context: Context<'_>) -> Result<C::Reply> {
        let mut registry = Registry::load(context.root, context.store)?;
        let worker = Worker {
            root: context.root,
            registry: &mut registry,
            store: context.store,
            peer: &self.caller.peer,
            epoch: self.caller.epoch,
            now: Moment {
                wall: context.wall,
                boot_ms: capsid_host::boot_time()?.ms,
            },
        };
        self.call.execute(worker, context.keyring)
    }
}

macro_rules! worker_calls {
    ($($request:ty => $reply:ty, $route:ident;)*) => {
        $(
            impl Call for $request {
                type Reply = $reply;

                fn route(&self) -> Route {
                    Route::$route
                }
            }
        )*
    };
}

worker_calls! {
    WorkerPoll => Polled, Execution;
    WorkerReport => Reported, Observations;
    ImageRequest => Option<Image>, Image;
    Upload => bool, Upload;
    // How much of the file the controller has.
    DatasetUpload => u64, DatasetUpload;
    BackupUpload => Vec<Missing>, BackupUpload;
}

impl WorkerCall for WorkerPoll {
    type Reply = Held;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<Held> {
        poll(worker, &self, keyring)
    }
}

impl WorkerCall for WorkerReport {
    type Reply = Reported;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Reported> {
        report(worker, &self)
    }
}

impl WorkerCall for ImageRequest {
    type Reply = Option<Image>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Option<Image>> {
        chunks::image(worker, &self)
    }
}

impl WorkerCall for Artifact {
    type Reply = ArtifactSource;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<ArtifactSource> {
        chunks::source(worker, self)
    }
}

impl WorkerCall for UploadCheck {
    type Reply = UploadTarget;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<UploadTarget> {
        chunks::upload(worker, &self)
    }
}

impl WorkerCall for DatasetCheck {
    type Reply = Option<u64>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Option<u64>> {
        chunks::dataset_output(worker, &self)
    }
}

impl WorkerCall for BackupCheck {
    type Reply = Option<ProjectId>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Option<ProjectId>> {
        chunks::backup(worker, self)
    }
}

impl WorkerCall for InSession<GuestCall> {
    type Reply = GuestReply;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<GuestReply> {
        guest(worker, self, keyring)
    }
}

impl WorkerCall for RouteCallRequest {
    type Reply = Decision;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Decision> {
        let (root, now) = (worker.root, worker.now.wall);
        worker.execute_edge(self.session, |store, _| {
            calls::decide(root, store, &self.call, now)
        })
    }
}

impl WorkerCall for EnterRequest {
    type Reply = Option<Entered>;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<Option<Entered>> {
        let now = worker.now.wall;
        let ticket = ContentDigest::of(self.ticket.as_bytes());
        worker.execute_edge(self.session, |store, _| {
            Ok(store.enter(&keyring.root()?, &self.host, ticket.hex(), now)?)
        })
    }
}

impl WorkerCall for EdgeApiRequest {
    type Reply = ();

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<()> {
        worker.execute_edge(self.session, |store, _| {
            if !self.names_host() {
                return Err(Error::invalid(format!(
                    "{} is not an origin of {}",
                    self.origin, self.host
                )));
            }

            if !store.serves_api(&self.host)? {
                return Err(Error::denied(format!(
                    "{} has no route to the API",
                    self.host
                )));
            }
            Ok(())
        })
    }
}

impl WorkerCall for BlobsRequest {
    type Reply = Vec<bool>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Vec<bool>> {
        let node = self.session.node;
        worker.execute(self.session, |store, _| {
            store.blobs_copied(node, &self.copied)?;
            Ok(store.blobs_kept(node, &self.asked)?)
        })
    }
}

impl WorkerCall for CheckRequest {
    type Reply = Vec<HeldBlob>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Vec<HeldBlob>> {
        let node = self.session.node;
        worker.execute(self.session, |store, _| {
            Ok(store.blobs_to_check(node, self.share, self.after.as_ref())?)
        })
    }
}

impl WorkerCall for LostRequest {
    type Reply = Vec<bool>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Vec<bool>> {
        let node = self.session.node;
        worker.execute(self.session, |store, _| {
            Ok(store.blobs_lost(node, &self.lost)?)
        })
    }
}

impl WorkerCall for KeyRequest {
    type Reply = Vec<u8>;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<Vec<u8>> {
        worker.execute(self.session, |store, _| {
            Ok(store
                .ledger_shard_key(keyring, self.session.node, self.shard)?
                .expose()
                .to_vec())
        })
    }
}

impl WorkerCall for FloorRequest {
    type Reply = Option<u64>;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Option<u64>> {
        let node = self.session.node;
        worker.execute(self.session, |store, _| {
            Ok(store.reader_floor(node, self.shard)?)
        })
    }
}

impl WorkerCall for ShardsRequest {
    type Reply = ShardPage;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<ShardPage> {
        let node = self.session.node;
        worker.execute(self.session, |store, _| {
            Ok(store.shards_after(node, self.ledger, self.after)?)
        })
    }
}

impl WorkerCall for LogSinksRequest {
    type Reply = LogSinks;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<LogSinks> {
        worker.execute(self.session, |store, _| {
            log_export::find(store, keyring, &self)
        })
    }
}

pub(crate) struct DirectCall {
    pub request: direct::DirectRequest,

    pub broker: Arc<Broker>,
}

impl WorkerCall for DirectCall {
    type Reply = direct::Reply;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<direct::Reply> {
        direct_attachment(worker, &self.request, &self.broker)
    }
}

impl WorkerCall for RoutePoll {
    type Reply = proxy_routes::RouteAssignment;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<proxy_routes::RouteAssignment> {
        proxy_routes::poll_routes(worker, self)
    }
}

impl WorkerCall for Close {
    type Reply = Released;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<Released> {
        proxy_routes::close(worker.registry, worker.peer, self, worker.now.wall)
    }
}

impl WorkerCall for WorkspaceDataRequest {
    type Reply = data::Plan;

    fn execute(self, worker: Worker<'_>, _: &Keyring) -> Result<data::Plan> {
        workspaces::execute(worker, self)
    }
}

impl WorkerCall for EgressCall {
    type Reply = Answer;

    fn execute(self, worker: Worker<'_>, keyring: &Keyring) -> Result<Answer> {
        egress_authority::execute(worker, self.0, keyring)
    }
}

pub(crate) struct WorkspaceDataCheck {
    pub peer: PeerDigest,

    pub source: Source,

    pub node: NodeId,
}

impl Request for WorkspaceDataCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let registry = Registry::load(context.root, context.store)?;
        if registry
            .authorize(&self.peer, context.wall, Role::Worker)?
            .node
            != self.node
        {
            return Err(Error::denied(
                "workspace source credential changed its node",
            ));
        }

        workspace::authorize(context.store, self.source, self.node, Phase::Serving)?;
        Ok(())
    }
}

pub(crate) struct AttachmentCheck {
    pub target: Destination,

    pub access: Access,
}

impl Request for AttachmentCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        attachment::check_destination(context.store, &self.target, self.access, context.wall)
    }
}

pub struct ConfigurePeer(pub Box<capsid_p2p::Config>);

impl Request for ConfigurePeer {
    type Reply = ();

    fn run(self, mut context: Context<'_>) -> Result<()> {
        context.refresh_admission()?;
        context.admission.configure_peer_profile(&self.0)
    }
}

fn guest(
    worker: Worker<'_>,
    request: InSession<GuestCall>,
    keyring: &Keyring,
) -> Result<GuestReply> {
    let (root, now) = (worker.root, worker.now.wall);
    worker.execute(request.session, |store, _| {
        guest::execute(
            root,
            store,
            keyring,
            request.session.node,
            &request.asked,
            now,
        )
    })
}

fn direct_attachment(
    worker: Worker<'_>,
    request: &direct::DirectRequest,
    broker: &Broker,
) -> Result<direct::Reply> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    let (target, access, plan) =
        registry.with_execution(peer, request.session, epoch, now, |_| {
            broker.direct_target(request)
        })?;
    let closing = matches!(request.action, direct::Action::Close);
    registry.with_attachment_execution(
        peer,
        request.session,
        epoch,
        (!closing).then_some(&plan),
        now,
        |report| {
            if !report.has(Capability::DirectAttachments) {
                return Err(Error::denied(
                    "worker does not advertise direct attachments",
                ));
            }

            let ready = closing || attachment::ready(store, &target, access, now.wall)?;
            broker.direct_apply(request, ready)
        },
    )
}

fn poll(worker: Worker<'_>, request: &WorkerPoll, keyring: &Keyring) -> Result<Held> {
    let now = worker.now.wall;
    let node = request.session.node;
    let cluster = worker.registry.identity.info.id;
    let nodes = worker.registry.list_nodes_in(worker.epoch, worker.now)?;
    let controllers = worker.registry.controller_nodes()?;
    let revoked = worker.registry.list_revoked(now)?;
    let read_at = Instant::now();
    let openers = Openers::read(worker.registry, read_at)?;
    worker.execute(request.session, |store, report| {
        let receipt = request.receipt.as_ref();
        if let Some(created) = store.worker_unadopted(node, receipt)? {
            let Some(inventory) = &request.inventory else {
                return Ok(Held {
                    polled: Polled {
                        unadopted: Some(created),
                        ..Polled::empty(request.session)
                    },
                    routed: false,
                });
            };
            store.adopt_worker(node, receipt, inventory, now)?;
        }

        let mut polled = Polled {
            commands: store.worker_commands(node, receipt)?,
            withdrawn_gpus: Some(store.list_withdrawn_gpus(node)?)
                .filter(|withdrawn| *withdrawn != request.withdrawn_gpus),
            strays: store.worker_strays(node)?,
            ledgers: Some(store.followed_ledgers(node)?)
                .filter(|followed| *followed != request.ledgers),
            ..Polled::empty(request.session)
        };
        if report.has(Capability::Volumes) {
            let snapshot = store.volume_snapshot(cluster, node)?;
            let held = request.volumes == Some(remote::digest(&snapshot)?);
            polled.volumes = (!held).then_some(snapshot);
        }

        let mut routed = false;
        if report.has(Capability::PrivateNetworks) {
            let networks = store.list_private_networks()?;
            let held = request.private_networks.as_ref() == Some(&networks_digest(&networks)?);
            routed = !networks.is_empty();
            polled.private_networks = (!held).then_some(networks);
        }

        // Every worker may own or keep durable shards, or run durable
        // sandboxes, whether or not it serves private networks.
        routed |= store.has_durable_routes()? || store.has_ledger_routes()?;
        let routes = RouteTable::compile(store, &nodes, &openers, revoked, node, now)?;
        match routes.digest() {
            Ok(digest) if request.private_routes.as_ref() == Some(&digest) => {
                store.commits().loads().record_table(node, read_at);
            }
            Ok(_) => polled.private_routes = Some(routes),
            Err(error) => polled.errors.push(reason::of(&error)),
        }

        let share = Share::compile(store, keyring, &nodes, &controllers, node, now)?;
        routed |= report.edge.is_some() || report.serves_ingress();
        match share.digest() {
            Ok(digest) if request.edge.as_ref() == Some(&digest) => {}
            Ok(_) => polled.edge = Some(share),
            Err(error) => polled.errors.push(reason::of(&error)),
        }
        Ok(Held { polled, routed })
    })
}

pub(crate) fn networks_digest(networks: &[Network]) -> Result<ContentDigest> {
    Ok(ContentDigest::of(&serde_json::to_vec(networks)?))
}

fn report(worker: Worker<'_>, request: &WorkerReport) -> Result<Reported> {
    let WorkerReport {
        session,
        receipt,
        changes,
    } = request;
    let now = worker.now.wall;
    let node = session.node;
    let cluster = worker.registry.identity.info.id;
    let controllers = worker.registry.controller_nodes()?;
    worker.execute(*session, |store, report| {
        store.worker_receipt(node, receipt.as_ref())?;
        let (mut acknowledged, mut refused) = (Vec::new(), Vec::new());
        for observation in &changes.observations {
            match store.worker_observation(node, observation, now) {
                Ok(()) => acknowledged.push(ObservationAck {
                    instance: observation.instance.id,
                    attempt: observation.instance.attempt,
                    sequence: observation.sequence,
                }),
                // A controller that can't write says nothing about the observation.
                Err(error) if error.is_busy() => return Err(error.into()),
                Err(error) => refused.push(Refusal {
                    instance: observation.instance.id,
                    reason: reason::of(&error),
                }),
            }
        }

        if let Some(facts) = &changes.volumes {
            if !report.has(Capability::Volumes) {
                return Err(Error::denied("worker has no volume capability"));
            }

            let snapshot = store.volume_snapshot(cluster, node)?;
            store.observe_volumes(&snapshot, facts, now)?;
        }

        store.report_volume_usage(node, &changes.volume_usage, now)?;
        if let Some(traffic) = &changes.traffic {
            check_edge(&controllers, store, node)?;
            store.report_traffic(traffic, now)?;
        }

        if let Some(shortage) = &changes.shortage {
            store.report_shortage(node, shortage, now)?;
        }

        store.settle_durable_shards(node, &changes.shards_settled)?;
        store.report_durable_activity(node, &changes.durables, &changes.alarms, now)?;
        if let Some(shards) = &changes.shards {
            shards.validate()?;
            store.report_durable_shards(node, shards, now)?;
        }

        store.settle_ledgers(node, &changes.ledgers_settled, now)?;
        store.stop_ledgers(node, &changes.ledgers_stopped, now)?;
        if let Some(ledgers) = &changes.ledgers {
            store.report_ledgers(node, ledgers, now)?;
        }

        if !changes.faults.is_empty() {
            store.report_faults(node, &changes.faults)?;
        }

        let (commits, wall, now) = (store.commits(), now, Instant::now());
        if let Some(shortage) = &changes.shortage {
            commits.loads().record_shortage(node, shortage.clone(), now);
        }

        if let Some(busy) = &changes.busy {
            commits.loads().record_busy(busy, wall, now);
        }

        if let Some(images) = &changes.images {
            commits.loads().record_images(node, images.clone(), now);
        }

        if let Some(calls) = &changes.calls {
            commits.loads().record_calls(node, calls.clone(), now);
        }

        if let Some(usage) = &changes.usage {
            commits.loads().record_usage(node, usage.clone(), now);
        }
        Ok(Reported {
            session: *session,
            acknowledged,
            refused,
        })
    })
}
