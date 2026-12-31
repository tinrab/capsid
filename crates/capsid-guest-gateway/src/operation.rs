use std::{collections::BTreeSet, time::Duration};

use capsid_model::{
    AttemptId, CallId, CheckpointId, CustomObjectId, FunctionId, InstanceId, LedgerId, Name,
    NodeId, RequestId, UploadId, VolumeId,
    bucket::{Access, Conditions, CopyObject, Dropped, ListQuery, Write},
    ca::SignRequest,
    event,
    function::{
        AnswersRequest, CancelRequest, Part, PartRequest, Payload, ReceiveRequest, Report,
        SendRequest, SleepRequest, StepName, StreamRequest, SubmitRequest,
    },
    kind::{PutFinalizerRequest, PutStatusRequest, WorkClaim},
    kms,
    ledger::{CreateShardsRequest, ReaderReport, SnapshotObject},
    logs::LogStream,
    script::{CronClaim, EventClaim, MeterReport, Validation},
    workload::Spec,
};
use capsid_protocol::{
    ContentDigest,
    identity::{CertificateRequest, IssueRequest, TokenRequest},
    secrets::{CredentialsRequest, SecretsRequest},
};
use serde::{Deserialize, Serialize};

// How long the leader holds one question before it answers as things stand.
pub const DECISION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCall {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    // The script of the instance's project that a script host acts for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,

    pub operation: GuestOperation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestOperation {
    Child(ChildOperation),

    Function(FunctionOperation),

    // What a script host serves; only a script host may ask.
    Script(ScriptOperation),

    // The workload whose roles a sandbox's request to the project API acts
    // with.
    Workload,

    Kind(KindOperation),

    // Credentials that name the calling attempt.
    Token(TokenRequest),

    Certificate(CertificateRequest),

    // The values of the secrets the attempt's spec binds.
    Secrets(SecretsRequest),

    // The credentials issuers create for the attempt.
    Credentials(CredentialsRequest),

    // The events of the instance's project, of the kinds its spec reads.
    Events(event::Query),

    // Where a request to the durable `key` of the class `class`, which the
    // instance's spec lists, goes: a script class's shard, or the sandbox
    // of an image class's key, which starts if it isn't up.
    Durable {
        class: Name,

        key: String,
    },

    // The buckets the instance's spec binds.
    Buckets,

    // An object of a bucket the instance's spec binds.
    Bucket {
        bucket: Name,

        operation: BucketOperation,
    },

    // A certificate or the roots of the authority `name`, which the caller
    // binds.
    Ca {
        name: Name,

        operation: CaOperation,
    },

    // A use of the KMS key that the caller binds as `name`.
    Kms {
        name: Name,

        operation: kms::Operation,
    },

    // A private service the instance's attachment allows, and how many of
    // its backends are ready; waits while the version is still `after`.
    Service {
        name: String,

        #[serde(default)]
        after: Option<String>,

        #[serde(default)]
        wait_ms: u64,
    },

    // The attempt's answer to the stop it was told of.
    AnswerStop,

    // The ledger the acting script binds as `name`, pinned to its ID.
    ScriptLedger {
        name: String,
    },

    // Which shards of the ledger `ledger` the replica should have, whose binding
    // sets `assign`; waits while the list's version is still `after`. The time
    // is of the clock that counts since its host started.
    Shards {
        ledger: Name,

        #[serde(default)]
        after: Option<String>,

        ready: BTreeSet<u32>,

        asked_ms: u64,

        wait_ms: u64,
    },

    // How far the replica's service is in a ledger that it binds as its reader.
    ReportReader {
        ledger: Name,

        report: ReaderReport,
    },

    // New shards of a ledger that the caller binds to append.
    CreateLedgerShards {
        ledger: LedgerId,

        request: CreateShardsRequest,
    },

    // Keeps the bucket objects that the snapshot of a shard names, whose ledger
    // the caller binds to append, before the snapshot goes to the sequencer.
    KeepSnapshotObjects {
        ledger: LedgerId,

        shard: u32,

        index: u64,

        objects: Vec<SnapshotObject>,
    },

    // The key of a checkpoint that the attempt captures or restores. The
    // worker asks for it; no guest route does.
    CheckpointKey(CheckpointId),

    // The key of a volume that the instance mounts, which the worker holds.
    // The worker asks for it; no guest route does.
    VolumeKey(VolumeId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CaOperation {
    Issue(IssueRequest),

    // A host certificate of an SSH authority for the guest's own key.
    SignHost(SignRequest),

    Bundle,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BucketOperation {
    // Whether the instance may send or read the bytes of an object, before
    // they move.
    Admit(BlobAdmission),

    // Records an object whose blob a majority of its holders hold.
    Put {
        #[serde(default)]
        request: Option<RequestId>,

        write: Write,

        // The workers that hold its blob.
        holders: Vec<NodeId>,
    },

    Copy {
        #[serde(default)]
        request: Option<RequestId>,

        copy: CopyObject,
    },

    Head {
        key: String,
    },

    // An object, with the way to its bytes.
    Read {
        key: String,
    },

    Delete {
        key: String,

        #[serde(default)]
        conditions: Conditions,
    },

    DeleteMany {
        objects: Vec<(String, Conditions)>,

        after: Option<Dropped>,
    },

    List {
        query: ListQuery,
    },
}

// The bytes that a guest's worker asks to move.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobAdmission {
    // A blob that an object of the bucket holds.
    Read {
        digest: ContentDigest,
    },

    // New bytes, whose digest and perhaps size nobody knows yet.
    Upload {
        upload: UploadId,

        bytes: Option<u64>,
    },

    // The blob that an upload became, which `holders` are to hold.
    Write {
        digest: ContentDigest,

        bytes: u64,

        holders: Vec<NodeId>,
    },
}

impl BucketOperation {
    pub(crate) fn access(&self) -> Access {
        match self {
            Self::Admit(BlobAdmission::Read { .. })
            | Self::Head { .. }
            | Self::Read { .. }
            | Self::List { .. } => Access::Read,
            Self::Admit(BlobAdmission::Upload { .. } | BlobAdmission::Write { .. })
            | Self::Put { .. }
            | Self::Copy { .. }
            | Self::Delete { .. }
            | Self::DeleteMany { .. } => Access::Write,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ScriptOperation {
    List,

    Load {
        version: ContentDigest,
    },

    Validated {
        version: ContentDigest,

        validation: Validation,
    },

    Claim {
        script: String,

        claim: CronClaim,
    },

    Meters {
        report: MeterReport,
    },

    // Claims or renews delivering the script's events, past what the last
    // batch delivered.
    Events {
        script: String,

        claim: EventClaim,
    },

    // The script of the host's project that a request to the project API
    // comes from.
    Caller {
        script: String,
    },
}

// A kind's reconciler at work on the kind of the caller's project that it
// reconciles: the script a script host acts for, or the caller's workload.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum KindOperation {
    // The objects that changed, waiting while none did.
    Work {
        kind: String,

        claim: WorkClaim,
    },

    Status {
        kind: String,

        object: CustomObjectId,

        status: PutStatusRequest,
    },

    Finalizer {
        kind: String,

        object: CustomObjectId,

        finalizer: PutFinalizerRequest,
    },
}

impl KindOperation {
    pub fn kind(&self) -> &str {
        match self {
            Self::Work { kind, .. } | Self::Status { kind, .. } | Self::Finalizer { kind, .. } => {
                kind
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FunctionOperation {
    // A function's sandbox asks for a call, and says how it ended.
    Next {
        holding: BTreeSet<CallId>,

        output_from: u64,

        wait_ms: u64,
    },

    Report(Report),

    // It could not get ready for calls.
    SetUpFailed {
        error: String,
    },

    // The rest is for a guest whose spec lets it call the function.
    Submit {
        function: String,

        request: SubmitRequest,
    },

    Answers {
        function: FunctionId,

        request: AnswersRequest,
    },

    Stream {
        function: FunctionId,

        request: StreamRequest,
    },

    // Both sides send large values in parts: a caller its input, and a runner
    // its result.
    KeepPart {
        function: Option<String>,

        part: Part,
    },

    ResultPart {
        function: FunctionId,

        request: PartRequest,
    },

    InputPart(PartRequest),

    Cancel {
        function: FunctionId,

        request: CancelRequest,
    },

    // A call that the sandbox runs reads and records its steps, and starts
    // its sleeps and waits for messages.
    Step {
        call: CallId,

        name: StepName,
    },

    RecordStep {
        call: CallId,

        name: StepName,

        value: Payload,
    },

    Sleep {
        call: CallId,

        name: StepName,

        request: SleepRequest,
    },

    Receive {
        call: CallId,

        name: StepName,

        request: ReceiveRequest,
    },

    // A message for a call of a function that the guest may call.
    Send {
        function: FunctionId,

        request: SendRequest,
    },
}

impl GuestOperation {
    pub fn wait(&self) -> Duration {
        match self {
            Self::Secrets(request) => Duration::from_millis(request.wait_ms).min(DECISION_TIMEOUT),
            Self::Credentials(request) => {
                Duration::from_millis(request.wait_ms).min(DECISION_TIMEOUT)
            }
            Self::Events(query) => {
                Duration::from_millis(query.wait_ms.unwrap_or(0)).min(DECISION_TIMEOUT)
            }
            Self::Service { wait_ms, .. }
            | Self::Shards { wait_ms, .. }
            | Self::Kind(KindOperation::Work {
                claim: WorkClaim { wait_ms, .. },
                ..
            })
            | Self::Function(
                FunctionOperation::Next { wait_ms, .. }
                | FunctionOperation::Stream {
                    request: StreamRequest { wait_ms, .. },
                    ..
                }
                | FunctionOperation::Answers {
                    request: AnswersRequest { wait_ms, .. },
                    ..
                },
            ) => Duration::from_millis(*wait_ms).min(DECISION_TIMEOUT),
            _ => Duration::ZERO,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildOperation {
    Spawn {
        request: RequestId,

        spec: Box<Spec>,

        // The object of a kind that owns the child, which a script names.
        #[serde(default)]
        owner: Option<CustomObjectId>,
    },

    List,

    Inspect {
        name: String,
    },

    Logs {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        #[serde(default)]
        stream: LogStream,

        #[serde(default)]
        offset: u64,
    },

    Exec {
        request: RequestId,

        name: String,

        #[serde(default)]
        replica: u16,

        argv: Vec<String>,

        #[serde(default)]
        timeout_ms: Option<u64>,
    },

    // What the command of `request` wrote from `offset` on.
    ExecRead {
        request: RequestId,

        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        #[serde(default)]
        offset: u64,
    },

    Remove {
        request: RequestId,

        name: String,
    },

    Result {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        #[serde(default)]
        offset: u64,
    },
}
