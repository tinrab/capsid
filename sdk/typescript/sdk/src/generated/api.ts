// Written by scripts/generate.ts from schema/api.json; don't edit by hand.

export type Acquisition = {
  request_id: RequestId;
  revision: RevisionId;
  state: AcquisitionState;
};

export type AcquisitionState = {
  kind: "deferred";
} | {
  kind: "queued";
} | {
  kind: "acquiring";
  stage: RunStage;
} | {
  kind: "ready";
  resolved: InstanceSpec;
} | {
  kind: "failed";
  reason: string;
};

export type Activity = {
  active: number;
  target: PublicationTarget;
};

export type AdmissionDecision = {
  kind: "allowed";
} | {
  kind: "changed";
  paths: string[];
} | {
  kind: "refused";
  reason: string;
} | {
  allowed: boolean;
  kind: "failed";
  reason: string;
};

export type AdmissionOutcome = {
  decision: AdmissionDecision;
  hook: string;
  project: string;
};

export type Allowance = {
  budget: DisruptionBudget;
  ready: number;
  required: number;
};

export type Answer = {
  call: CallId;
  outcome?: PayloadOutcome | null;
  place?: Place | null;
};

export type AnswersRequest = {
  calls: CallId[];
  received?: CallId[];
  wait_ms?: number;
};

export type ApiEndpoint = {
  address: string;
  node: NodeId;
};

export type ApiKeyId = string;

export type Appended = {
  epoch: number;
  generation: number;
  index: number;
};

export type ApplyObjectRequest = {
  if_revision?: number | null;
  request_id: RequestId;
  spec: unknown;
};

export type Artifact = {
  digest: string;
  size_bytes: number;
};

export type AssignedLedgerShard = {
  release_ms?: number | null;
  role: LedgerShardRole;
  shard: number;
};

export type AssignedLedgerShards = {
  shards: AssignedLedgerShard[];
  version: string;
};

export type AttachmentByNetworkId = {
  allow?: string[];
  callers?: string[];
  http?: HttpRule[];
  network: NetworkId;
  provide?: string[];
};

export type AttachmentByNetworkTarget = {
  allow?: string[];
  callers?: string[];
  http?: HttpRule[];
  network: string;
  provide?: string[];
};

export type Attempt = {
  id: AttemptId;
  instance: InstanceId;
  observed: ObservedState;
};

export type AttemptId = string;

export type Authority = {
  epoch: ReporterEpoch;
  policy_generation: number;
  reporter: ReporterId;
};

export type AuthorityId = string;

export type AutoscaleDecision = {
  accepted_at: number;
  desired_replicas: number;
  measured: Measured;
  policy_generation: number;
  previous_replicas: number;
  request_id: RequestId;
  workload_generation: number;
};

export type AutoscalePolicy = {
  cpu_percent?: number | null;
  max_replicas?: number;
  min_replicas?: number;
  scale_down_window_ms?: number;
  scale_up_window_ms?: number;
  source?: Source;
};

export type AutoscaleStatus = {
  measured?: Measured | null;
  missing: Reporter[];
  progress: Progress;
  target?: number | null;
};

export type BackupId = string;

export type BackupPolicy = {
  keep: number;
  schedule: string;
};

export type Blocked = {
  reason: string;
  workers?: WorkerRejection[];
};

export type BoundLedger = {
  access: LedgerAccess;
  assign: boolean;
  name: string;
  reader?: string | null;
};

export type BucketAccess = "read" | "write";

export type BucketBinding = {
  access: BucketAccess;
  bucket?: BucketId | null;
  name: string;
};

export type BucketId = string;

export type BundleMount = {
  bundle: string;
  target: string;
};

export type CaAccess = "trust" | "issue";

export type CaBinding = {
  access?: CaAccess;
  name: string;
};

export type Call = {
  caller?: Principal | null;
  errors?: number;
  from: ProjectId;
  function: FunctionId;
  function_name: string;
  id: CallId;
  input?: Stored | null;
  keep_ms: number;
  losses?: number;
  parameters?: Record<string, string>;
  place?: Place | null;
  project: ProjectId;
  read?: boolean;
  revision: number;
  scheduled?: boolean;
  state: CallState;
  stream?: boolean;
  submitted_at: number;
  waiting?: FunctionWaiting | null;
};

export type CallId = string;

export type CallState = {
  kind: "queued";
  not_before?: number | null;
} | {
  kind: "running";
  started_at: number;
} | {
  finished_at: number;
  kind: "finished";
  outcome: StoredOutcome;
} | {
  expired_at: number;
  kind: "expired";
};

export type CancelRequest = {
  calls: CallId[];
};

export type Category = "not_found" | "conflict" | "precondition_failed" | "busy" | "quota_exceeded" | "storage_full" | "invalid_input" | "permission_denied" | "unauthenticated" | "timed_out" | "unsupported" | "internal";

export type Certificate = {
  bundle: string;
  certificate: string;
  expires_at: number;
  key: string;
  spiffe_id: string;
};

export type CertificateFile = {
  ca: string;
  lifetime_ms?: number | null;
  name: string;
  names: string[];
};

export type Change = "created" | "updated" | "removed";

export type ChangeRequest = {
  change: SandboxChange;
  request_id: RequestId;
};

export type CheckResult = {
  kind: "success";
} | {
  kind: "file_missing";
} | {
  kind: "connection_failed";
} | {
  kind: "timeout";
} | {
  kind: "invalid_response";
} | {
  code: number;
  kind: "http_status";
} | {
  kind: "command_failed";
  outcome: ExitOutcome;
} | {
  kind: "command_unavailable";
} | {
  kind: "stale";
} | {
  kind: "worker_stopped";
};

export type CheckStatus = {
  failures: number;
  last_result?: CheckResult | null;
  ready: boolean;
  successes: number;
};

export type Checkpoint = {
  copy?: Copied | null;
  create_request: RequestId;
  created_by?: Principal | null;
  export?: Export | null;
  filled_by?: AttemptId | null;
  holder: NodeId;
  id: CheckpointId;
  instance: InstanceId;
  keep_running?: boolean;
  last_error?: string | null;
  manifest?: Manifest | null;
  name?: string | null;
  page_cache?: PageCache | null;
  project: ProjectId;
  purpose?: Purpose;
  replica?: ReplicaOf | null;
  restores: AttemptId[];
  secrets?: SecretId[];
  shared?: boolean;
  source_attempt: AttemptId;
  state: CheckpointState;
  volumes?: VolumeSpec[];
};

export type CheckpointAttached = {
  application: Artifact;
  kernel: Artifact;
  runtime: "firecracker";
  runtime_disk: Artifact;
} | {
  runtime: "gvisor";
};

export type CheckpointCreateRequest = {
  instance: string;
  keep_running?: boolean;
  name?: string | null;
  page_cache?: PageCache | null;
  request_id: RequestId;
};

export type CheckpointId = string;

export type CheckpointPhase = "preparing" | "quiesced" | "bound" | "running";

export type CheckpointPrograms = {
  host_kernel: string;
  runtime: "firecracker";
  vmm: Artifact;
} | {
  agent: string;
  runsc: string;
  runtime: "gvisor";
};

export type CheckpointSettings = {
  page_cache?: PageCache;
  track_changes?: boolean;
};

export type CheckpointState = {
  kind: "creating";
} | {
  kind: "sealing";
} | {
  kind: "captured";
} | {
  kind: "ready";
} | {
  attempt?: AttemptId | null;
  kind: "restoring";
  request_id: RequestId;
} | {
  busy?: boolean;
  error: string;
  kind: "failed";
  source_running: boolean;
} | {
  kind: "deleting";
} | {
  kind: "deleted";
};

export type CheckpointStatus = {
  attempt: AttemptId;
  checkpoint: CheckpointId;
  free_mib?: number | null;
  phase: CheckpointPhase;
  source_attempt: AttemptId;
  version: number;
};

export type ChildBudget = {
  images: string[];
  max: number;
  memory_mib: number;
  vcpus: number;
};

export type ChildInspection = {
  acquisition?: Acquisition | null;
  autoscale?: Inspection | null;
  candidate?: Instance | null;
  disruption?: Allowance | null;
  instance?: Instance | null;
  job?: Run | null;
  job_submission?: Run | null;
  name: string;
  owner?: CustomObjectId | null;
  publication?: Publication | null;
  replicas: ReplicaInspection[];
  revision: Revision;
  source: Acquisition;
  submission?: DesiredSelection | null;
  workload: Workload;
};

export type ChildLogs = {
  attempt: AttemptId;
  next: number;
  offset: number;
  text: string;
  truncated: boolean;
};

export type Claim = {
  backups?: BackupPolicy | null;
  gid?: number;
  path: string;
  rebuild?: boolean;
  size_mib: number;
  uid?: number;
};

export type Claimant = {
  data?: string | null;
  index: number;
  writer: Writer;
};

export type Claimed = {
  epoch: number;
  generation: number;
  index: number;
};

export type Command = {
  argv: string[];
  environment?: Record<string, string>;
  user?: string | null;
  working_directory?: string | null;
};

export type CommandStatus = {
  attempt: AttemptId;
  exit?: ExitOutcome | null;
  next: number;
  offset: number;
  request_id: RequestId;
  stderr: string;
  stdout: string;
  timed_out: boolean;
};

export type CommitRequest = {
  base_process?: boolean;
  name: string;
  request_id: RequestId;
};

export type Compatibility = {
  architecture: string;
  cpu_digest: string;
  programs: CheckpointPrograms;
};

export type Completion = {
  application_end: number;
  attempt: Attempt;
  serial_end: number;
};

export type Concurrency = "skip" | "queue" | "replace";

export type Control = {
  consecutive: number;
  phase: RestartPhase;
  restarts: number;
};

export type Copied = {
  node: NodeId;
  whole?: boolean;
};

export type CreateLink = {
  embed?: string[];
  kind: LinkKind;
  ttl_ms?: number;
};

export type CreateRequest = {
  request_id: RequestId;
  spec: InstanceSpec;
};

export type CreateShardsRequest = {
  request_id: RequestId;
  shards: NewLedgerShard[];
};

export type CreateTokenRequest = {
  name: string;
  on?: ObjectTarget | null;
  request_id: RequestId;
  role: string;
  ttl_ms: number;
};

export type Created = {
  bearer: string;
  token: Token;
};

export type Creation = {
  instance: Instance;
  operation: Operation;
};

export type CredentialBinding = {
  environment?: Record<string, CredentialPart>;
  issuer: string;
};

export type CredentialPart = "username" | "password" | "url";

export type CustomObject = {
  created_at: number;
  finalizers?: string[];
  generation: number;
  id: CustomObjectId;
  kind: KindId;
  kind_name: string;
  name: string;
  project: ProjectId;
  removing_since?: number | null;
  revision: number;
  spec: unknown;
  status?: unknown;
  updated_at: number;
};

export type CustomObjectId = string;

export type DatasetContent = {
  manifest: string;
  mib: number;
  number: number;
};

export type DatasetId = string;

export type DatasetMount = {
  dataset: string;
  pinned?: Pinned | null;
  target: string;
  version?: Selected;
  writable?: boolean;
};

export type Delay = "never" | {
  after_ms: number;
};

export type DeployRequest = {
  lease_ms?: number | null;
  spec: FunctionSpec;
};

export type DesiredSelection = {
  generation: number;
  replicas: number;
  revision: RevisionId;
  template_generation: number;
};

export type DesiredState = "running" | "stopped" | "absent";

export type Detail = {
  kind: "worker";
  worker: NodeId;
} | {
  attempt: AttemptId;
  kind: "attempt";
} | {
  kind: "restored";
  taken_at: number;
} | {
  kind: "asleep";
  reason: SleepReason;
} | {
  kind: "stalled";
} | {
  kind: "resumed";
  stalled_since: number;
} | {
  kind: "nearly_full";
} | {
  instance: InstanceId;
  kind: "instance";
} | {
  kind: "revision";
  revision: RevisionId;
} | {
  kind: "replicas";
  replicas: number;
} | {
  kind: "update";
  reason?: string | null;
  revision: RevisionId;
  state: string;
} | {
  kind: "traffic";
  percent?: number | null;
  revision: RevisionId;
} | {
  binding: string;
  error?: string | null;
  kind: "credential";
  state: string;
  username: string;
} | {
  instance: InstanceId;
  kind: "replica_bound";
  ordinal: number;
  replica: ReplicaId;
  revision: RevisionId;
} | {
  kind: "rollout";
  ordinal: number;
  phase: EventPhase;
  replica: ReplicaId;
  revision: RevisionId;
} | {
  kind: "replica_blocked";
  ordinal: number;
  reason: string;
  replica: ReplicaId;
} | {
  kind: "replica_unblocked";
  ordinal: number;
  replica: ReplicaId;
} | {
  kind: "replica_removed";
  ordinal: number;
  replica: ReplicaId;
} | {
  action: string;
  by?: string | null;
  instance: InstanceId;
  kind: "action";
  ordinal: number;
} | {
  kind: "stage";
  stage: RunStage;
} | {
  kind: "admission";
  outcome: AdmissionOutcome;
} | {
  attempts: number;
  kind: "attempts";
} | {
  kind: "deployed";
  revision: number;
} | {
  kind: "sandboxes";
  max: number;
  warm: number;
} | {
  address: string;
  kind: "route";
  target: string;
} | {
  kind: "reason";
  reason: string;
} | {
  before: number;
  from?: InstanceId | null;
  generation: number;
  kind: "shard_moved";
  reason: MoveReason;
  to: InstanceId;
} | {
  before: number;
  from?: NodeId | null;
  generation: number;
  kind: "segment_moved";
  reason: SegmentReason;
  to: NodeId;
} | {
  from?: InstanceId | null;
  kind: "shard_assigned";
  to?: InstanceId | null;
} | {
  kind: "replica_damaged";
  worker: NodeId;
} | {
  kind: "replicas_forgotten";
  left: number;
} | {
  generation: number;
  kind: "generation";
} | {
  kind: "status";
} | {
  finalizers: string[];
  kind: "finalizers";
} | {
  instance: InstanceId;
  kind: "failed_over";
  worker: NodeId;
};

export type Direction = "up" | "down";

export type Disruption = {
  handover_ms?: number;
  max_unavailable?: number | null;
  min_ready?: number | null;
};

export type DisruptionBudget = {
  min_ready: number;
} | {
  max_unavailable: number;
};

export type Done = "no" | "unknown";

export type Egress = ("none" | "closed" | "public") | {
  policy: string;
} | {
  allow: EgressAllowed;
} | {
  follows: PolicyUse;
};

export type EgressAllowed = {
  hosts?: string[];
  public?: boolean;
  secrets?: string[];
};

export type EgressChange = {
  set: Egress;
} | {
  edit: EgressEdit;
};

export type EgressEdit = {
  allow?: string[];
  deny?: string[];
  secrets?: string[];
};

export type EgressHostTraffic = {
  host: string;
  port: number;
  traffic: EgressTraffic;
};

export type EgressId = string;

export type EgressLeft = {
  bytes?: number | null;
  requests?: number | null;
};

export type EgressPolicy = ("none" | "closed" | "public") | {
  follows: PolicyUse;
};

export type EgressRefusal = {
  at: number;
  host: string;
  port?: number | null;
  reason: EgressRefusalReason;
};

export type EgressRefusalReason = "not_allowed" | "no_rule" | "certificate_refused" | "protected_address" | "limit_reached";

export type EgressStatus = {
  hosts: EgressHostTraffic[];
  left?: EgressLeft | null;
  policy?: PolicyReference | null;
  refusals: EgressRefusal[];
  refused: number;
};

export type EgressTraffic = {
  bytes: number;
  connections: number;
  requests: number;
};

export type Entry = {
  gid: number;
  kind: EntryKind;
  lossy?: boolean;
  mode: number;
  modified_at: number;
  name: string;
  size: number;
  target?: string | null;
  uid: number;
};

export type EntryHeader = {
  claim?: number | null;
  committed_at: number;
  epoch: number;
  generation: number;
  index: number;
  kind: LedgerEntryKind;
  request_id: RequestId;
  size_bytes: number;
  successors?: number[];
  writer: Writer;
};

export type EntryKind = "file" | "directory" | "symlink" | "other";

export type Event = {
  at: number;
  change: Change;
  details?: Detail[];
  kind: EventKind;
  name?: string | null;
  object: string;
  project: ProjectId;
  project_name?: string | null;
  sequence?: number;
  state: string;
};

export type EventKind = "instance" | "workload" | "job_run" | "run" | "volume" | "checkpoint" | "backup" | "cluster_backup" | "workspace" | "durable" | "durable_shard" | "ledger" | "ledger_shard" | "job_group" | "function" | "script_version" | "pool" | "route" | "gpu" | "budget" | "admission" | "object" | "fault";

export type EventPhase = "preparing" | "starting" | "switching" | "draining" | "retiring" | "aborting" | "succeeded" | "failed";

export type ExecOutput = {
  exit?: ExitOutcome | null;
  next: number;
  offset: number;
  stderr?: string;
  stdout?: string;
  timed_out?: boolean;
};

export type ExecOverrides = {
  environment?: Record<string, string>;
  user?: string | null;
  working_directory?: string | null;
};

export type ExecRequest = {
  argv: string[];
  bundles?: BundleMount[];
  expected_attempt?: AttemptId | null;
  initial_size?: Size | null;
  options?: Options;
  overrides?: ExecOverrides;
  request_id: RequestId;
};

export type ExecutionLifecycle = {
  kind: "paused";
} | {
  kind: "removing";
} | {
  kind: "removed";
} | {
  kind: "quiescing";
} | {
  kind: "cancelling";
} | {
  kind: "retiring";
} | {
  kind: "draining";
} | {
  kind: "asleep";
} | {
  blocked?: string | null;
  kind: "waking";
} | {
  kind: "running";
};

export type ExitOutcome = {
  kind: "code";
  value: number;
} | {
  kind: "signal";
  value: number;
} | {
  kind: "unhealthy";
};

export type Export = "requested" | "ready";

export type FailoverPolicy = "retain" | "replace_unreachable";

export type FailureBody = {
  failure: Category;
  reason: string;
};

export type FailureRetirement = {
  incident: RequestId;
  node: NodeId;
};

export type FaultId = string;

export type Filesystem = "ext4" | "ext4_quota";

export type FilesystemUse = {
  available_bytes: number;
  inodes: number;
  inodes_used: number;
  size_bytes: number;
  used_bytes: number;
};

export type Fork = {
  checkpoint?: CheckpointId | null;
  created_by?: Principal | null;
  instances?: InstanceId[];
  project: ProjectId;
  request: ForkRequest;
  source?: InstanceId | null;
  state: ForkState;
  target: string;
};

export type ForkRequest = {
  append_ledgers?: string[];
  names: string[];
  network?: string | null;
  placement?: Rules | null;
  queued?: boolean;
  request_id: RequestId;
};

export type ForkState = {
  kind: "capturing";
} | {
  kind: "starting";
} | {
  kind: "started";
} | {
  category: Category;
  kind: "undoing";
  reason: string;
} | {
  category: Category;
  kind: "failed";
  reason: string;
};

export type Format = "json" | "pickle";

export type FsOperation = {
  follow?: boolean;
  op: "stat";
  path: string;
} | {
  after?: string | null;
  op: "list";
  path: string;
} | {
  length: number;
  offset: number;
  op: "read";
  path: string;
} | {
  create: boolean;
  data: string;
  mode?: number | null;
  offset: number;
  op: "write";
  path: string;
  truncate: boolean;
} | {
  mode?: number | null;
  op: "set";
  path: string;
  size?: number | null;
  times?: Times | null;
} | {
  op: "mkdir";
  parents: boolean;
  path: string;
} | {
  missing_ok: boolean;
  op: "remove";
  path: string;
  recursive: boolean;
} | {
  from: string;
  op: "rename";
  to: string;
};

export type FsReply = {
  entry: Entry;
  kind: "stat";
} | {
  entries: Entry[];
  kind: "listed";
  next?: string | null;
} | {
  data: string;
  end: boolean;
  kind: "read";
} | {
  kind: "done";
};

export type FsRequest = {
  expected_attempt?: AttemptId | null;
  operation: FsOperation;
};

export type Function = {
  blocked?: string | null;
  created_by?: Principal | null;
  failures?: number;
  id: FunctionId;
  lease?: Lease | null;
  max_sandboxes: number;
  name: string;
  pace?: Pace;
  project: ProjectId;
  retry_at?: number | null;
  revision: number;
  schedule?: ScheduleState | null;
  shared?: boolean;
  state: FunctionState;
  warm: number;
};

export type FunctionContent = {
  inline: string;
} | {
  file: string;
} | {
  parts: string[];
};

export type FunctionId = string;

export type FunctionSpec = {
  argv?: string[];
  buckets?: BucketBinding[];
  bundles?: BundleMount[];
  ca?: CaBinding[];
  calls_per_sandbox?: number;
  checkpoint?: CheckpointSettings;
  children?: ChildBudget | null;
  containers?: boolean;
  datasets?: DatasetMount[];
  durables?: string[];
  egress?: Egress;
  entrypoint?: string | null;
  environment?: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: IdentityDelivery;
  idle_ms?: number;
  image: string;
  init?: InitStep[];
  kms?: KmsBinding[];
  ledgers?: LedgerBinding[];
  lifetime_ms?: number | null;
  liveness?: Probe | null;
  max_age_ms?: number | null;
  max_parameter_sets?: number;
  max_sandboxes?: number;
  mounts?: VolumeMountRequest[];
  name: string;
  placement?: Rules;
  pre_stop?: string[];
  preemptible?: boolean;
  priority?: Priority;
  private_network?: AttachmentByNetworkTarget | null;
  published_ports?: string[];
  pull_policy?: PullPolicy | null;
  readiness?: Probe | null;
  resources?: Resources;
  restart?: RestartPolicy;
  retries?: number;
  reuse?: boolean;
  runtime?: Runtime;
  schedule?: Schedule | null;
  screen?: boolean;
  secrets?: SecretsDelivery;
  setup_timeout_ms?: number;
  shared?: boolean;
  sidecars?: Sidecar[];
  snapshot?: boolean;
  stop_grace_ms?: number | null;
  stop_signal?: Signal | null;
  tags?: Labels;
  target_calls?: number | null;
  timeout_ms?: number;
  user?: string | null;
  warm?: number;
  working_directory?: string | null;
  workspaces?: WorkspaceMountRequest[];
};

export type FunctionState = "active" | "removing" | "removed";

export type FunctionWaiting = {
  kind: "sleep";
  name: string;
  until: number;
} | {
  kind: "message";
  name: string;
  until: number;
};

export type GpuRoom = {
  free: number;
  kind: string;
  usable: number;
};

export type GrantRequest = {
  object: ObjectTarget;
  request_id: RequestId;
  role: string;
  subject: SubjectTarget;
  ttl_ms?: number | null;
};

export type GuestIdentity = {
  address?: string | null;
  attempt: AttemptId;
  children?: ChildBudget | null;
  egress: EgressPolicy;
  instance: InstanceId;
  labels: Labels;
  ledgers: BoundLedger[];
  name: string;
  node: NodeId;
  ordinal?: number | null;
  replica?: string | null;
  resources: Resources;
  volumes: MountedVolume[];
  workload?: string | null;
};

export type GuestResult = {
  kind: "capabilities";
  workspace_mounts: boolean;
} | {
  kind: "checkpoint";
  status: CheckpointStatus;
} | {
  kind: "workspace_mount";
  status: MountStatus;
  version: number;
} | {
  kind: "workspaces_pending";
  message: string;
  version: number;
} | {
  kind: "credentials_pending";
  message: string;
} | {
  kind: "state";
  state: GuestState;
} | {
  busy: boolean;
  kind: "activity";
} | {
  kind: "volume_use";
  volumes: Used[];
} | {
  kind: "exec";
  output: ExecOutput;
} | {
  bytes: string;
  kind: "logs";
  next: number;
  offset: number;
  truncated: boolean;
} | {
  bytes: string;
  kind: "result";
  offset: number;
  size: number;
} | {
  kind: "no_result";
} | {
  bytes: string;
  kind: "stream";
  offset: number;
} | {
  kind: "accepted";
} | {
  category: Category;
  kind: "error";
  message: string;
};

export type GuestState = {
  kind: "ready";
} | {
  kind: "files_ready";
} | {
  kind: "starting";
  phase: LifecyclePhase;
} | {
  application_ready: boolean;
  kind: "running";
  pid: number;
  readiness?: CheckStatus | null;
  set_up?: boolean;
  sidecars?: SidecarStatus[];
} | {
  kind: "launch_failed";
  message: string;
} | {
  kind: "init_failed";
  message: string;
} | {
  kind: "exited";
  outcome: ExitOutcome;
};

export type GuestWorkspaceMount = {
  access: WorkspaceAccess;
  attachment: WorkspaceAttachmentId;
  generation: number;
  grant: WorkspaceGrantId;
  target: string;
  user: string;
};

export type Handover = {
  deadline_at: number;
  reason: StopReason;
  stage: HandoverStage;
};

export type HandoverStage = "shards" | "told" | "answered";

export type Holder = {
  data?: string | null;
  state: HolderState;
  writer: Writer;
};

export type HolderState = "running" | "stopped" | "unknown";

export type HolderView = {
  address: string;
  replica?: string | null;
};

export type HostSettings = {
  egress?: Egress;
  max_replicas?: number;
  memory_mib?: number;
  replicas?: number;
  runtime?: Runtime;
  vcpus?: number;
};

export type HttpRule = {
  callers?: string[];
  headers?: Record<string, string>;
  methods?: string[];
  path: string;
  service: string;
  upgrade?: boolean;
};

export type IdempotentRequest = {
  request_id: RequestId;
};

export type IdentityDelivery = {
  certificate?: boolean;
  certificates?: CertificateFile[];
  tokens?: TokenFile[];
};

export type Image = {
  configuration: ObjectSpec;
  defaults: ImageDefaults;
  layers: ImageLayer[];
  manifest: ObjectSpec;
};

export type ImageDefaults = {
  command: string[];
  entrypoint: string[];
  environment: Record<string, string>;
  stop_signal: string;
  user: string;
  working_directory: string;
};

export type ImageHistory = {
  name: NamedImage;
  versions: ImageVersion[];
};

export type ImageInspection = {
  image: Image;
  name?: NamedImage | null;
  version?: ImageVersion | null;
};

export type ImageLayer = {
  blob: ObjectSpec;
  diff_id: string;
  expanded_bytes: number;
  files: number;
};

export type ImageList = {
  images: NamedImage[];
  requests: ImageOperation[];
};

export type ImageNameId = string;

export type ImageOperation = {
  name: string;
  project: ProjectId;
  request_id: RequestId;
  state: ImageRequestState;
};

export type ImageOrigin = {
  digest: string;
  kind: "pull";
  reference: string;
} | {
  kind: "import";
} | {
  context?: string | null;
  kind: "build";
} | {
  instance: InstanceId;
  kind: "commit";
  name: string;
} | {
  image: string;
  kind: "tag";
  project?: ProjectId | null;
};

export type ImageRemoveRequest = {
  image: string;
};

export type ImageRequestState = {
  kind: "queued";
  reason?: PendingReason | null;
} | {
  kind: "resolving";
} | {
  kind: "transferring";
} | {
  kind: "checking";
} | {
  image: Tagged;
  kind: "ready";
} | {
  category: Category;
  kind: "failed";
  reason: string;
};

export type ImageRollbackRequest = {
  image: string;
  request_id: RequestId;
};

export type ImageTagRequest = {
  image: string;
  name: string;
  request_id: RequestId;
};

export type ImageVersion = {
  bytes: number;
  created_at: number;
  created_by?: Principal | null;
  image: string;
  number: number;
  origin: ImageOrigin;
};

export type InitStep = {
  argv: string[];
  environment?: Record<string, string>;
  name: string;
  timeout_ms?: number | null;
  user?: string | null;
  working_directory?: string | null;
};

export type Inspection = {
  generation: number;
  http_lifecycle?: ExecutionLifecycle | null;
  last_decision?: AutoscaleDecision | null;
  mode: Mode;
  policy: AutoscalePolicy;
  queue?: QueueState | null;
  queue_lifecycle?: ExecutionLifecycle | null;
  status?: AutoscaleStatus | null;
  workload: WorkloadId;
};

export type Instance = {
  arrived?: boolean;
  attempt: AttemptId;
  captured_secrets?: SecretId[];
  changes?: number;
  completion?: Completion | null;
  created_by?: Principal | null;
  creation_input?: RunSpec | null;
  desired: DesiredState;
  fault?: InstanceFault | null;
  gpu_kind?: string | null;
  handover?: Handover | null;
  id: InstanceId;
  job_group?: JobGroupId | null;
  lifetime_ends_at?: number | null;
  network_mib: number;
  observed: ObservedState;
  operation: OperationId;
  previous_attempt?: AttemptId | null;
  private_address?: string | null;
  project: ProjectId;
  pruned_attempts?: number;
  publisher?: WorkloadId | null;
  replaced_by?: InstanceId | null;
  restart?: Control;
  runs_since: number;
  saves?: Saves;
  script_host?: boolean;
  sleep?: Sleep | null;
  sleep_error?: string | null;
  spec: InstanceSpec;
  stalled_since?: number | null;
  startup_workspaces?: RequiredMount[];
  stops_for?: StopsFor | null;
  worker: NodeId;
};

export type InstanceAction = {
  kind: "pause";
} | {
  attempt: AttemptId;
  kind: "kill";
} | {
  kind: "clock";
  offset_ms: number;
} | {
  kind: "disk_slow";
  per_second: number;
  volume: number;
} | {
  attempt: AttemptId;
  kind: "disk_fail";
  volume: number;
} | {
  kind: "disk_full";
  volume: number;
} | {
  attempt: AttemptId;
  kind: "lose_writes";
} | {
  attempt: AttemptId;
  kind: "lose_volumes";
};

export type InstanceFault = {
  action: InstanceAction;
  ends_at: number;
  fault: FaultId;
};

export type InstanceId = string;

export type InstanceRequest = {
  expected_attempt?: AttemptId | null;
  request_id: RequestId;
};

export type InstanceSpec = {
  argv: string[];
  auto_remove?: boolean;
  buckets?: BucketBinding[];
  bundles?: BundleMount[];
  ca?: CaBinding[];
  checkpoint?: CheckpointSettings;
  children?: ChildBudget | null;
  datasets?: DatasetMount[];
  durables?: string[];
  egress?: EgressPolicy;
  environment: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: IdentityDelivery;
  image: string;
  image_mib?: number;
  kms?: KmsBinding[];
  ledgers?: LedgerBinding[];
  lifetime_ms?: number | null;
  mounts?: VolumeMount[];
  name: string;
  placement?: Rules;
  preemptible?: boolean;
  priority?: Priority;
  private_network?: AttachmentByNetworkId | null;
  process?: ProcessSettings;
  published_ports?: string[];
  rebuild?: RebuildableVolumes | null;
  resources: Resources;
  restart?: RestartPolicy;
  runtime?: Runtime;
  screen?: boolean;
  secrets?: SecretsDelivery;
  sleep_after_ms?: number | null;
  standby?: Standby;
  standby_every_ms?: number | null;
  tags?: Labels;
  workspaces?: WorkspaceMount[];
};

export type JobGroupId = string;

export type JobOutcome = {
  attempt: AttemptId;
  kind: "exited";
  outcome: ExitOutcome;
} | {
  attempt?: AttemptId | null;
  category?: Category | null;
  kind: "failed";
  reason: string;
} | {
  attempt: AttemptId;
  kind: "timed_out";
  observed: ObservedState;
} | {
  attempt?: AttemptId | null;
  kind: "cancelled";
};

export type JobRunId = string;

export type JobState = {
  kind: "pending";
} | {
  attempt: AttemptId;
  kind: "preparing";
} | {
  attempt: AttemptId;
  kind: "watching";
  started_at: number;
} | {
  attempt: AttemptId;
  kind: "unknown";
  reason: string;
  started_at: number;
} | {
  attempt: AttemptId;
  kind: "stopping";
  stop: RequestId;
  timed_out: boolean;
} | {
  blocked?: Blocked | null;
  kind: "retrying";
  plan: RetryPlan;
} | {
  kind: "finished";
  result: JobOutcome;
};

export type KeptPart = {
  digest: string;
};

export type KindId = string;

export type KindSpec = {
  resync_every_ms?: number | null;
  schema: unknown;
  script?: string | null;
  workload?: string | null;
};

export type KmsAccess = "encrypt" | "all";

export type KmsBinding = {
  access?: KmsAccess;
  name: string;
};

export type Labels = Record<string, string>;

export type Lease = {
  expires_at: number;
  length_ms: number;
};

export type LedgerAccess = "read" | "append";

export type LedgerAppendTo = {
  data?: string | null;
  data_base64?: string | null;
  epoch?: number | null;
  expect_next?: number | null;
  request_id?: RequestId | null;
  shard?: number;
};

export type LedgerAssignmentRequest = {
  after?: string | null;
  ledger: string;
  ready?: number[];
  wait_ms?: number | null;
};

export type LedgerBinding = {
  access: LedgerAccess;
  assign?: boolean;
  followers?: number | null;
  ledger?: LedgerId | null;
  name: string;
  reader?: string | null;
};

export type LedgerCause = "expect_next" | "epoch" | "not_holder" | "released" | "ended" | "parent" | "successor" | "snapshot" | "request_id" | "trimmed";

export type LedgerEnd = {
  index: number;
  successors?: number[];
};

export type LedgerEntryKind = "data" | "claim" | "release" | "end";

export type LedgerId = string;

export type LedgerReadFrom = {
  from: number;
  shard: number;
};

export type LedgerReadRequest = {
  limit?: number | null;
  shards: LedgerReadFrom[];
  wait_ms?: number;
};

export type LedgerReaderPosition = {
  index: number;
  shard: number;
};

export type LedgerReaderReport = {
  positions: LedgerReaderPosition[];
};

export type LedgerSetRequest = {
  hold_mib?: number | null;
  keep_snapshots?: number | null;
  max_mib?: number | null;
  max_shards?: number | null;
};

export type LedgerShardAppend = {
  append: number;
  shard: number;
  appended: Appended;
} | {
  append: number;
  shard: number;
  failed: LedgerWriteFailure;
} | {
  append: number;
  shard: number;
  skipped: {
    after: number;
  };
};

export type LedgerShardFailure = {
  failure: Category;
  reason: string;
};

export type LedgerShardList = {
  all?: boolean;
  shards: ListedLedgerShard[];
  version: number;
};

export type LedgerShardParent = {
  epoch: number;
  shard: number;
};

export type LedgerShardRead = {
  shard: number;
  page: PageHeader;
} | {
  shard: number;
  failure: LedgerShardFailure;
};

export type LedgerShardRole = "hold" | "follow";

export type LedgerShardState = "active" | "lost" | "removed";

export type LedgerShardTail = {
  shard: number;
  tail: Tail;
} | {
  shard: number;
  failure: LedgerShardFailure;
};

export type LedgerTailRequest = {
  shards: number[];
};

export type LedgerWriteFailure = {
  cause?: LedgerCause | null;
  done: Done;
  ended?: LedgerEnd | null;
  epoch?: number | null;
  failure: Category;
  holder?: Holder | null;
  next?: number | null;
  reason: string;
  retry_after_ms?: number | null;
};

export type Lifecycle = {
  kind: "active";
} | {
  kind: "deleting";
} | {
  kind: "removed";
};

export type LifecycleEvent = {
  sequence: number;
  for_memory: boolean;
  kind: "sleeping";
} | {
  sequence: number;
  kind: "woke";
  slept_ms: number;
} | {
  sequence: number;
  kind: "forked";
} | {
  sequence: number;
  kind: "resumed";
} | {
  sequence: number;
  kind: "restored";
  lost_ms: number;
} | {
  sequence: number;
  deadline_at: number;
  kind: "stopping";
  reason: string;
};

export type LifecyclePage = {
  events: LifecycleEvent[];
  next: number;
};

export type LifecyclePhase = "init" | "sidecars";

export type Limits = {
  attempt_history: number;
  connections_per_replica: number;
  function_sandboxes: number;
  group_concurrency: number;
  instances_per_worker: number;
  pool_members: number;
  pool_wait_ms: number;
  published_ports: number;
  replicas: number;
  unfinished_calls: number;
  workloads: number;
};

export type Link = {
  expires_at: number;
  id: LinkId;
  url: string;
};

export type LinkId = string;

export type LinkKind = "view" | "control" | "devtools";

export type ListedLedgerShard = {
  ended?: LedgerEnd | null;
  epoch: number;
  holder?: Claimant | null;
  note?: string | null;
  parent?: LedgerShardParent | null;
  shard: number;
  snapshot?: SnapshotRef | null;
  state: LedgerShardState;
  version: number;
  writable: boolean;
};

export type LiveLink = {
  created_at: number;
  created_by: Principal;
  expires_at: number;
  id: LinkId;
  kind: LinkKind;
};

export type Manifest = {
  attached: CheckpointAttached;
  compatibility: Compatibility;
  id: CheckpointId;
  instance: InstanceId;
  left_volumes?: Modified[];
  mode: RuntimeMode;
  project: ProjectId;
  sealed?: SealedFiles | null;
  source_attempt: AttemptId;
  spec: InstanceSpec;
  version: number;
};

export type Measured = {
  active: number;
  cpu_percent?: number | null;
  waiting: number;
};

export type Meter = "vcpu_seconds" | "memory_mib_seconds" | "gpu_seconds" | "instance_seconds" | "disk_mib_seconds" | "snapshot_mib_seconds" | "image_mib_seconds" | "dataset_mib_seconds" | "script_invocations" | "script_cpu_ms" | "function_calls" | "route_requests" | "route_mib" | "durable_mib_seconds" | "durable_requests" | "ledger_mib_seconds" | "ledger_append_mib" | "ledger_appends" | "bucket_mib_seconds" | "bucket_writes";

export type Migration = {
  node: NodeId;
  request_id: RequestId;
};

export type Mode = {
  kind: "active";
} | {
  kind: "paused";
  reason: string;
};

export type Modified = {
  nanoseconds: number;
  seconds: number;
};

export type MountState = "mounting" | "mounted" | "busy" | "detaching" | "failed" | "detached";

export type MountStatus = {
  binding: GuestWorkspaceMount;
  message?: string | null;
  state: MountState;
};

export type MountedVolume = {
  path: string;
  read_only: boolean;
  replaced: number;
};

export type MoveReason = "assign" | "rebalance" | "failover" | "drain";

export type NamedImage = {
  current: ImageVersion;
  foreign?: boolean;
  id: ImageNameId;
  name: string;
  project: ProjectId;
  share: Share;
  used_at?: number | null;
};

export type NetworkId = string;

export type NewCall = {
  id: CallId;
  input: Payload;
  parameters?: Record<string, string>;
  stream?: boolean;
};

export type NewLedgerShard = {
  note?: string | null;
  parent?: LedgerShardParent | null;
};

export type NodeId = string;

export type Object = {
  id: string;
  kind: ObjectKind;
};

export type ObjectKind = "cluster" | "project" | "instance" | "workload" | "job_group" | "pool" | "function" | "durable" | "script" | "hook" | "kind" | "object" | "volume" | "backup" | "checkpoint" | "image" | "bundle" | "network" | "route" | "api_key" | "ledger" | "bucket" | "dataset" | "workspace" | "secret" | "kms" | "ca" | "egress" | "fault" | "token" | "oidc" | "session" | "access" | "role" | "activity" | "usage" | "metrics" | "profile" | "restriction";

export type ObjectSpec = {
  bytes: number;
  digest: string;
};

export type ObjectTarget = {
  kind: ObjectKind;
  name?: string | null;
};

export type Observation = {
  received_at: number;
  report: Report;
};

export type ObservedState = {
  kind: "pending";
  reason?: PendingReason | null;
  stage: StartupStage;
} | {
  application_ready: boolean;
  changes?: number;
  kind: "running";
  readiness?: CheckStatus | null;
  sidecars?: SidecarStatus[];
} | {
  kind: "stopped";
  outcome?: ExitOutcome | null;
} | {
  category?: Category | null;
  kind: "failed";
  reason: string;
  stage: StartupStage;
} | {
  kind: "interrupted";
  outcome?: ExitOutcome | null;
} | {
  kind: "unknown";
  reason: string;
} | {
  kind: "deleting";
} | {
  kind: "removed";
};

export type OidcId = string;

export type Operation = {
  action: OperationKind;
  attempt?: AttemptId | null;
  id: OperationId;
  instance: InstanceId;
  request_id: RequestId;
  source?: OperationSource;
  state: OperationState;
};

export type OperationId = string;

export type OperationKind = "create" | "start" | "stop" | "remove";

export type OperationSource = "operator" | "restart" | "rollout" | "job";

export type OperationState = {
  kind: "pending";
} | {
  kind: "complete";
} | {
  category?: Category | null;
  kind: "failed";
  reason: string;
};

export type Options = {
  stdin?: boolean;
  timeout_ms?: number | null;
  tty?: boolean;
};

export type Ordering = "ordered" | "parallel";

export type Overrun = "refuse" | "stop";

export type Pace = {
  call_ms: number;
  setup_ms: number;
};

export type Page = {
  events: Event[];
  next: number;
  truncated: boolean;
};

export type PageCache = "auto" | "drop" | "keep";

export type PageHeader = {
  ended?: LedgerEnd | null;
  entries: EntryHeader[];
  generation: number;
  next: number;
  tail: number;
  trimmed?: SnapshotRef | null;
};

export type Part = {
  data: string;
};

export type PartRequest = {
  call: CallId;
  index: number;
};

export type Payload = {
  data?: string;
  format: Format;
  parts?: string[];
};

export type PayloadOutcome = {
  kind: "returned";
  value: Payload;
} | {
  error: Payload;
  kind: "raised";
} | {
  kind: "timed_out";
  timeout_ms: number;
} | {
  kind: "failed";
  reason: string;
} | {
  kind: "cancelled";
};

export type PendingReason = "cpu_capacity" | "memory_capacity" | "gpu_capacity" | "gpu_unusable" | "disk_capacity" | "reservations_unavailable" | "resource_capacity" | "authority_unavailable" | "fetching_image" | "preparing_image" | "fetching_bundle" | "fetching_dataset" | "preparation_unavailable" | "checkpoint_key" | "volume_key";

export type Period = "day" | "month";

export type Pinned = {
  content?: DatasetContent | null;
  dataset: DatasetId;
  project: ProjectId;
};

export type Place = {
  attempt: AttemptId;
  instance: InstanceId;
  output_from: number;
  output_to?: number | null;
};

export type Plan = {
  attempt: AttemptId;
  not_before: number;
  previous: ObservedState;
  start_request: RequestId;
  stop_request: RequestId;
};

export type PolicyReference = {
  id: EgressId;
  revision: number;
};

export type PolicyUse = {
  id: EgressId;
  public: boolean;
};

export type Preference = {
  labels: Labels;
  weight: number;
};

export type Principal = {
  kind: "root";
} | {
  id: TokenId;
  kind: "token";
  name: string;
} | {
  instance: InstanceId;
  kind: "guest";
  name: string;
  workload?: WorkloadId | null;
} | {
  id: ScriptId;
  kind: "script";
  name: string;
} | {
  authority: AuthorityId;
  kind: "ssh";
  name: string;
  principal: string;
} | {
  kind: "person";
  name: string;
  provider: OidcId;
  provider_name: string;
  session: SessionId;
} | {
  id: ApiKeyId;
  kind: "api_key";
  name: string;
} | {
  id: RouteId;
  kind: "route";
};

export type Priority = number;

export type Probe = {
  kind: "file";
  path: string;
} | {
  failure_threshold: number;
  interval_ms: number;
  kind: "http";
  path: string;
  port: number;
  success_threshold: number;
  timeout_ms: number;
} | {
  failure_threshold: number;
  interval_ms: number;
  kind: "tcp";
  port: number;
  success_threshold: number;
  timeout_ms: number;
} | {
  argv: string[];
  failure_threshold: number;
  interval_ms: number;
  kind: "command";
  success_threshold: number;
  timeout_ms: number;
};

export type ProcessIdentity = {
  pid: number;
  start_ticks: number;
};

export type ProcessSettings = {
  containers?: boolean;
  init?: InitStep[];
  liveness?: Probe | null;
  pre_stop?: string[];
  readiness?: Probe | null;
  sidecars?: Sidecar[];
  snapshot?: boolean;
  stop_grace_ms?: number;
  stop_signal: Signal;
  user: string;
  working_directory: string;
};

export type Progress = {
  kind: "paused";
} | {
  kind: "blocked";
  reason: string;
} | {
  kind: "balanced";
} | {
  direction: Direction;
  kind: "at_limit";
} | {
  direction: Direction;
  kind: "observing";
} | {
  direction: Direction;
  kind: "limited";
} | {
  kind: "incomplete";
} | {
  kind: "scaling";
};

export type Project = {
  created_at: number;
  created_by?: Principal | null;
  domains?: string[];
  id: ProjectId;
  kind?: string | null;
  labels?: Labels;
  name: string;
  parent?: ProjectId | null;
  path: string;
  profile?: string | null;
  removal?: Removal | null;
  restriction?: Restriction;
  script_host?: HostSettings;
  suspension?: Suspension | null;
};

export type ProjectCreateRequest = {
  kind?: string | null;
  labels?: Labels;
  path: string;
  profile?: string | null;
  request_id: RequestId;
};

export type ProjectId = string;

export type Publication = {
  bound: boolean;
  connections: Record<string, number>;
  error?: string | null;
  generation?: number | null;
  process?: ProcessIdentity | null;
  sampled_at?: number | null;
  targets: PublicationTarget[];
  waiting: number;
};

export type PublicationTarget = {
  attempt: AttemptId;
  instance: InstanceId;
  revision: RevisionId;
};

export type PullPolicy = "missing" | "never";

export type Purpose = "kept" | "sleep" | "idle" | "pressure" | "displaced" | "move" | "reboot" | "save";

export type PutFinalizerRequest = {
  held: boolean;
  name: string;
};

export type PutKindRequest = {
  spec: KindSpec;
};

export type PutStatusRequest = {
  if_revision?: number | null;
  status: unknown;
};

export type QueuePhase = {
  deadline_at: number;
  kind: "quiescing";
} | {
  kind: "idle";
} | {
  kind: "cancelling";
  reason: string;
} | {
  kind: "cancelled";
} | {
  decision: RequestId;
  kind: "retiring";
} | {
  kind: "completed";
};

export type QueueRetirement = {
  authority: Authority;
  id: RequestId;
  phase: QueuePhase;
  policy_generation: number;
  target: PublicationTarget;
  workload_generation: number;
};

export type QueueState = {
  authority?: Authority | null;
  observation?: Observation | null;
  retirement?: QueueRetirement | null;
};

export type Quota = {
  budgets?: QuotaBudget[];
  gpu_kinds?: Record<string, number>;
  limits?: {
    api_keys?: number;
    bucket_mib?: number;
    buckets?: number;
    dataset_mib?: number;
    datasets?: number;
    disk_mib?: number;
    durable_classes?: number;
    durable_mib?: number;
    functions?: number;
    gpus?: number;
    image_mib?: number;
    instances?: number;
    job_groups?: number;
    ledger_mib?: number;
    ledger_shards?: number;
    ledgers?: number;
    log_mib?: number;
    memory_mib?: number;
    networks?: number;
    pools?: number;
    projects?: number;
    routes?: number;
    scripts?: number;
    secrets?: number;
    sessions?: number;
    snapshot_mib?: number;
    tokens?: number;
    vcpus?: number;
    workloads?: number;
    workspaces?: number;
  };
  requests_per_minute?: number | null;
  token_requests_per_minute?: number | null;
};

export type QuotaBudget = {
  amount: number;
  measure: string;
  overrun?: Overrun;
  period: Period;
};

export type RebuildableVolumes = {
  leased?: boolean;
  replaced?: Record<string, number>;
};

export type ReconcilerKind = {
  created_at: number;
  delivery?: ScriptDelivery | null;
  id: KindId;
  name: string;
  project: ProjectId;
  spec: KindSpec;
};

export type Rejection = {
  kind: "capacity";
  resource: Resource;
} | {
  kind: "held";
} | {
  kind: "max_per_worker";
} | {
  kind: "avoided";
} | {
  kind: "host_port";
} | {
  kind: "egress_policies";
} | {
  kind: "public_egress";
} | {
  kind: "private_network";
} | {
  kind: "ingress";
} | {
  kind: "workspaces";
} | {
  kind: "storage";
} | {
  kind: "execution";
} | {
  kind: "runtime";
} | {
  kind: "gpus";
} | {
  kind: "gpu_room";
} | {
  kind: "taint";
} | {
  kind: "labels";
} | {
  kind: "node";
} | {
  kind: "unavailable";
};

export type Relationship = {
  created_at: number;
  created_by: Principal;
  expires_at?: number | null;
  object: Object;
  object_name?: string | null;
  project?: ProjectId | null;
  role: string;
  subject: Subject;
  subject_name?: string | null;
};

export type Removal = {
  blocked?: string | null;
  request_id: RequestId;
  started_at: number;
};

export type RemoveObjectRequest = {
  force?: boolean;
};

export type RemoveRequest = {
  expected_attempt?: AttemptId | null;
  force?: boolean;
  request_id: RequestId;
};

export type RemovedImages = {
  steps?: number;
  versions: Tagged[];
};

export type Replica = {
  blocked?: Blocked | null;
  failure?: FailureRetirement | null;
  generation?: number;
  id: ReplicaId;
  node?: NodeId | null;
  ordinal: number;
  revision: RevisionId;
  rollout?: Rollout | null;
  run_request: RequestId;
  state: WorkloadState;
};

export type ReplicaId = string;

export type ReplicaInspection = {
  acquisition?: Acquisition | null;
  candidate?: Instance | null;
  instance?: Instance | null;
  replica: Replica;
  source: Acquisition;
};

export type ReplicaOf = {
  ordinal: number;
  workload: WorkloadId;
};

export type ReplicaState = "serving" | "starting" | "stopping";

export type ReplicaView = {
  address: string;
  labels?: Labels;
  ordinal?: number | null;
  ready: boolean;
  state: ReplicaState;
};

export type Report = {
  active: number;
  authority: Authority;
  oldest_waiting_ms?: number | null;
  queued: number;
  sequence: number;
  workers: Activity[];
};

export type Reporter = {
  kind: "publisher";
} | {
  kind: "proxy";
  node: NodeId;
} | {
  kind: "worker";
  node: NodeId;
};

export type ReporterEpoch = string;

export type ReporterId = string;

export type Request = {
  count?: number;
  kinds?: string[];
  memory_mib?: number;
};

export type RequestId = string;

export type RequiredMount = {
  access: WorkspaceAccess;
  attachment: WorkspaceAttachmentId;
  target: string;
};

export type Resource = "instances" | "cpu" | "memory" | "disk" | "gpus";

export type Resources = {
  gpu?: Request | null;
  memory_mib?: number;
  memory_reserve_mib?: number | null;
  shm_mib?: number | null;
  vcpus?: number;
  writable_mib?: number;
};

export type RestartPhase = {
  kind: "disabled";
} | {
  kind: "watching";
  running_since?: number | null;
} | {
  kind: "backoff";
  plan: Plan;
  waiting?: RestartWaiting | null;
} | {
  kind: "suspended";
} | {
  kind: "finished";
} | {
  kind: "blocked";
  reason: string;
};

export type RestartPolicy = "never" | "on_failure" | "unless_stopped";

export type RestartWaiting = {
  kind: "history";
} | {
  kind: "termination";
} | {
  kind: "capacity";
  reason: string;
};

export type RestoreReply = {
  checkpoint: Checkpoint;
  operation: Operation;
};

export type Restored = {
  backup: BackupId;
  taken_at?: number | null;
};

export type Restriction = {
  ceilings?: {
    dataset_mib?: number;
    durable_alarm_ms?: number;
    durable_shards?: number;
    durable_sockets?: number;
    durable_storage_mib?: number;
    durable_waiting?: number;
    function_idle_ms?: number;
    function_sandboxes?: number;
    function_setup_timeout_ms?: number;
    function_sleep_ms?: number;
    function_steps?: number;
    function_timeout_ms?: number;
    function_value_mib?: number;
    function_warm?: number;
    image_mib?: number;
    instance_gpus?: number;
    instance_lifetime_ms?: number;
    instance_memory_mib?: number;
    instance_priority?: number;
    instance_vcpus?: number;
    instance_writable_mib?: number;
    job_attempts?: number;
    job_timeout_ms?: number;
    ledger_append_rate?: number;
    ledger_entry_kib?: number;
    ledger_snapshot_mib?: number;
    ledger_storage_mib?: number;
    object_mib?: number;
    script_cpu_ms?: number;
    script_memory_mib?: number;
    script_stream_ms?: number;
    script_subrequests?: number;
    script_wait_until_ms?: number;
    script_wall_ms?: number;
    workload_replicas?: number;
  };
  quota?: Quota;
};

export type RetirementPhase = {
  kind: "withdrawing";
} | {
  deadline_at: number;
  kind: "draining";
};

export type Retry = "never" | "on_failure";

export type RetryPlan = {
  accepted_operation: OperationId;
  attempt: AttemptId;
  not_before: number;
  previous: ObservedState;
  start: RequestId;
  stop: RequestId;
};

export type Revert = {
  reason: string;
  revision: RevisionId;
  template_generation: number;
};

export type Revision = {
  id: RevisionId;
  mounts: VolumeMount[];
  seed?: CheckpointId | null;
  spec: Template;
  workload: WorkloadId;
  workspaces?: WorkspaceMount[];
};

export type RevisionId = string;

export type RevokeRequest = {
  object: ObjectTarget;
  role: string;
  subject: SubjectTarget;
};

export type Rollout = {
  cancel_remove: RequestId;
  cancel_stop: RequestId;
  generation?: number;
  migration?: Migration | null;
  phase: UpdatePhase;
  previous: Selection;
  previous_generation?: number;
  previous_instance: InstanceId;
  remove: RequestId;
  selection: Selection;
  settings: UpdateSettings;
  stop: RequestId;
};

export type RouteId = string;

export type Rules = {
  avoid?: string[];
  labels?: Labels;
  max_per_worker?: number | null;
  node?: NodeId | null;
  prefer?: Preference[];
  spread?: string | null;
  tolerate?: Labels;
};

export type Run = {
  attempts: number;
  id: JobRunId;
  last_failure?: JobOutcome | null;
  revision: RevisionId;
  state: JobState;
  unavailability?: Uncertainty | null;
  workload: WorkloadId;
};

export type RunIntent = {
  mounts?: VolumeMount[];
  project: ProjectId;
  request_id: RequestId;
  run: RunSpec;
  source: RunSource;
  state: RunState;
  workspaces?: WorkspaceMount[];
};

export type RunRequest = {
  request_id: RequestId;
  run: RunSpec;
};

export type RunResponse = Creation | RunIntent;

export type RunSource = {
  kind: "resolved";
  spec: InstanceSpec;
} | {
  kind: "awaited";
  request: RequestId;
};

export type RunSpec = {
  argv?: string[];
  auto_remove?: boolean;
  buckets?: BucketBinding[];
  bundles?: BundleMount[];
  ca?: CaBinding[];
  checkpoint?: CheckpointSettings;
  children?: ChildBudget | null;
  containers?: boolean;
  datasets?: DatasetMount[];
  durables?: string[];
  egress?: Egress;
  entrypoint?: string | null;
  environment?: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: IdentityDelivery;
  image: string;
  init?: InitStep[];
  kms?: KmsBinding[];
  ledgers?: LedgerBinding[];
  lifetime_ms?: number | null;
  liveness?: Probe | null;
  mounts?: VolumeMountRequest[];
  name: string;
  placement?: Rules;
  pre_stop?: string[];
  preemptible?: boolean;
  priority?: Priority;
  private_network?: AttachmentByNetworkTarget | null;
  published_ports?: string[];
  pull_policy?: PullPolicy | null;
  readiness?: Probe | null;
  resources?: Resources;
  restart?: RestartPolicy;
  runtime?: Runtime;
  screen?: boolean;
  secrets?: SecretsDelivery;
  sidecars?: Sidecar[];
  sleep_after_ms?: number | null;
  standby?: Standby;
  standby_every_ms?: number | null;
  stop_grace_ms?: number | null;
  stop_signal?: Signal | null;
  tags?: Labels;
  user?: string | null;
  working_directory?: string | null;
  workspaces?: WorkspaceMountRequest[];
};

export type RunStage = "capacity" | "quota" | "queued" | "resolving" | "transferring" | "checking";

export type RunState = {
  blocked?: Blocked | null;
  kind: "pending";
  stage: RunStage;
} | {
  instance: InstanceId;
  kind: "created";
} | {
  kind: "failed";
  reason: string;
} | {
  kind: "cancelled";
};

export type Runtime = "firecracker" | "gvisor" | "docker" | "host";

export type RuntimeMode = "jailed" | "confined";

export type SandboxChange = {
  egress?: EgressChange | null;
  lifetime?: Delay | null;
  sleep_after?: Delay | null;
  tags?: Record<string, string | null>;
};

export type Save = {
  checkpoint: CheckpointId;
  node: NodeId;
  taken_at: number;
};

export type Saves = {
  due_at?: number | null;
  error?: string | null;
  failures?: number;
  latest?: Save | null;
  next?: Save | null;
  restored?: CheckpointId | null;
  resuming?: boolean;
};

export type Schedule = {
  concurrency?: Concurrency;
  cron: string;
  input?: Payload;
  timezone?: string | null;
};

export type ScheduleState = {
  blocked?: string | null;
  last_slot: number;
  next_slot?: number | null;
  pending?: boolean;
  skipped?: number;
  started?: number;
};

export type ScriptDelivery = {
  after: number;
  held_until: number;
  holder?: AttemptId | null;
};

export type ScriptId = string;

export type SealedFiles = {
  memory: Artifact;
  private_disk: Artifact;
  state: Artifact[];
  used_memory_bytes: number;
  volumes?: Artifact[];
};

export type SecretId = string;

export type SecretsDelivery = {
  credentials?: Record<string, CredentialBinding>;
  environment?: Record<string, string>;
  files?: Record<string, string>;
};

export type SegmentReason = "assign" | "failover" | "drain" | "replace" | "forget" | "fault";

export type Selected = number | string;

export type Selection = {
  revision: RevisionId;
  run_request: RequestId;
};

export type ServiceView = {
  address: string;
  holder?: HolderView | null;
  name: string;
  ports: number[];
  ready: number;
  replicas: ReplicaView[];
  version: string;
  wakes?: boolean;
};

export type SessionEvent = {
  kind: "rejected";
  reason: SessionRejection;
} | {
  kind: "attached";
} | {
  kind: "gap";
  offset: number;
} | {
  bytes: string;
  kind: "data";
  offset: number;
  stderr: boolean;
} | {
  kind: "exit";
  outcome: ExitOutcome;
  timed_out?: boolean;
} | {
  kind: "error";
  message: string;
};

export type SessionId = string;

export type SessionInput = {
  bytes: string;
  kind: "data";
} | {
  kind: "resize";
  size: Size;
} | {
  kind: "eof";
} | {
  kind: "signal";
  signal: Signal;
};

export type SessionRejection = "unknown" | "busy" | "offset_ahead";

export type Settings = {
  backoff_ms?: number;
  concurrency?: Concurrency;
  max_attempts?: number;
  retry?: Retry;
  schedule?: string | null;
  timeout_ms?: number | null;
  timezone?: string | null;
};

export type Share = "private" | "subtree" | "cluster";

export type Sidecar = {
  argv: string[];
  environment?: Record<string, string>;
  name: string;
  readiness?: Probe | null;
  user?: string | null;
  working_directory?: string | null;
};

export type SidecarStatus = {
  name: string;
  ready: boolean;
  restarts?: number;
  running: boolean;
};

export type Signal = number;

export type SignalRequest = {
  expected_attempt?: AttemptId | null;
  signal: Signal;
};

export type Size = {
  columns: number;
  rows: number;
};

export type Sleep = {
  checkpoint: CheckpointId;
  reason: SleepReason;
  since: number;
  standby?: SleepCopy | null;
  standby_error?: string | null;
};

export type SleepCopy = {
  node: NodeId;
  volumes?: VolumeMove[];
  whole_since?: number | null;
};

export type SleepReason = "idle" | "requested" | "pressure" | "displaced" | "moving" | "reboot";

export type SnapshotObject = {
  bucket: string;
  etag: string;
  key: string;
};

export type SnapshotRef = {
  digest: string;
  epoch: number;
  holder?: Claimant | null;
  index: number;
  objects?: boolean;
  size_bytes: number;
};

export type Source = {
  connections_per_replica: number;
  kind: "connections";
} | {
  concurrency_per_replica: number;
  kind: "http";
} | {
  capacity_per_replica: number;
  idle_timeout_ms: number;
  kind: "queue";
  report_ttl_ms: number;
};

export type Standby = "none" | "asleep" | "always";

export type StartupStage = "admission" | "preparation" | "boot" | "workspaces" | "credentials" | "init" | "sidecars" | "application";

export type StopReason = "retire" | "update" | "drain" | "move";

export type StopsFor = "restore" | "remove";

export type Stored = {
  content: FunctionContent;
  format: Format;
};

export type StoredOutcome = {
  kind: "returned";
  value: Stored;
} | {
  error: Stored;
  kind: "raised";
} | {
  kind: "timed_out";
  timeout_ms: number;
} | {
  kind: "failed";
  reason: string;
} | {
  kind: "cancelled";
};

export type Subject = {
  id: TokenId;
  kind: "token";
} | {
  id: ScriptId;
  kind: "script";
} | {
  id: WorkloadId;
  kind: "workload";
} | {
  authority: AuthorityId;
  kind: "ssh";
  principal: string;
} | {
  kind: "person";
  name: string;
  provider: OidcId;
} | {
  kind: "group";
  name: string;
  provider: OidcId;
};

export type SubjectKind = "token" | "script" | "workload" | "ssh" | "person" | "group";

export type SubjectTarget = {
  kind: SubjectKind;
  name: string;
};

export type SubmitRequest = {
  batch?: boolean;
  calls: NewCall[];
  keep_ms?: number | null;
};

export type Submitted = {
  function: FunctionId;
  revision: number;
  window: number;
};

export type Suspension = {
  reason?: string | null;
  stopped: InstanceId[];
  suspended_at: number;
  until?: number | null;
};

export type Tagged = {
  image: string;
  name: string;
  number: number;
};

export type Tail = {
  ended?: LedgerEnd | null;
  epoch: number;
  first: number;
  generation: number;
  holder?: Holder | null;
  max_bytes: number;
  next: number;
  snapshot?: SnapshotRef | null;
  stored_bytes: number;
};

export type Tcp = {
  activation_timeout_ms?: number;
  idle_timeout_ms?: number;
  max_connections?: number;
  max_waiting?: number;
};

export type Template = {
  actions?: Record<string, Command>;
  argv?: string[];
  buckets?: BucketBinding[];
  bundles?: BundleMount[];
  ca?: CaBinding[];
  checkpoint?: CheckpointSettings;
  children?: ChildBudget | null;
  containers?: boolean;
  datasets?: DatasetMount[];
  durables?: string[];
  egress?: Egress;
  entrypoint?: string | null;
  environment?: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: IdentityDelivery;
  image: string;
  init?: InitStep[];
  job?: Settings | null;
  kind: WorkloadKind;
  kms?: KmsBinding[];
  ledgers?: LedgerBinding[];
  lifetime_ms?: number | null;
  liveness?: Probe | null;
  mounts?: VolumeMountRequest[];
  name: string;
  ordering?: Ordering;
  placement?: Rules;
  pre_stop?: string[];
  preemptible?: boolean;
  priority?: Priority;
  private_network?: AttachmentByNetworkTarget | null;
  published_ports?: string[];
  pull_policy?: PullPolicy | null;
  readiness?: Probe | null;
  resources?: Resources;
  restart?: RestartPolicy;
  runtime?: Runtime;
  screen?: boolean;
  secrets?: SecretsDelivery;
  seed?: string | null;
  sidecars?: Sidecar[];
  sleep_after_ms?: number | null;
  standby?: Standby | null;
  standby_every_ms?: number | null;
  stop_grace_ms?: number | null;
  stop_signal?: Signal | null;
  tags?: Labels;
  tcp?: Tcp;
  update?: UpdateSettings;
  user?: string | null;
  volumes?: Record<string, Claim>;
  working_directory?: string | null;
  workspaces?: WorkspaceMountRequest[];
};

export type Times = {
  accessed_at: number;
  modified_at: number;
};

export type Token = {
  created_at: number;
  created_by: Principal;
  expires_at: number;
  id: TokenId;
  name: string;
  project?: ProjectId | null;
  project_name?: string | null;
  revoked_at?: number | null;
};

export type TokenFile = {
  audience: string;
  lifetime_ms?: number | null;
  name: string;
};

export type TokenId = string;

export type Total = {
  cost?: string | null;
  hour?: number | null;
  meter: Meter;
  milli: number;
  name?: string | null;
  project: ProjectId;
};

export type Trimmed = {
  first: number;
  generation: number;
};

export type Uncertainty = {
  attempt: AttemptId;
  loss: FailureRetirement;
};

export type UpdatePhase = {
  blocked?: string | null;
  kind: "preparing";
} | {
  deadline_at?: number | null;
  kind: "starting";
  ready_since?: number | null;
} | {
  kind: "switching";
} | {
  deadline_at: number;
  kind: "draining";
} | {
  kind: "retiring";
} | {
  kind: "aborting";
  reason: string;
} | {
  kind: "succeeded";
} | {
  kind: "failed";
  reason: string;
};

export type UpdateSettings = {
  auto_revert?: boolean;
  canary?: number;
  canary_traffic?: number | null;
  drain_timeout_ms?: number;
  max_parallel?: number;
  min_healthy_ms?: number;
  progress_deadline_ms?: number;
  ready_timeout_ms?: number;
  strategy?: UpdateStrategy;
};

export type UpdateState = {
  kind: "progressing";
} | {
  kind: "paused";
} | {
  kind: "succeeded";
} | {
  kind: "failed";
  reason: string;
} | {
  kind: "reverting";
  reason: string;
  revision: RevisionId;
};

export type UpdateStatus = {
  deadline_at?: number | null;
  promoted?: boolean;
  reverts?: Revert | null;
  revision: RevisionId;
  started_at: number;
  state: UpdateState;
  template_generation: number;
  traffic?: number | null;
  updated?: number;
};

export type UpdateStrategy = "rolling" | "stop_before_start";

export type Used = {
  device: number;
  filesystem: FilesystemUse;
};

export type VolumeId = string;

export type VolumeMount = {
  read_only: boolean;
  target: string;
  volume: VolumeId;
};

export type VolumeMountRequest = {
  read_only?: boolean;
  target: string;
  volume: string;
};

export type VolumeMove = {
  from: VolumeId;
  request_id: RequestId;
  restored?: Restored | null;
  to?: VolumeId | null;
};

export type VolumeSpec = {
  filesystem?: Filesystem;
  gid: number;
  name: string;
  runtime?: Runtime;
  size_mib: number;
  uid: number;
};

export type Whoami = {
  api_endpoints?: ApiEndpoint[];
  controller?: NodeId | null;
  expires_at?: number | null;
  groups?: Subject[];
  principal: Principal;
  project?: string | null;
  roles?: Relationship[];
};

export type Work = {
  held: boolean;
  more?: boolean;
  next: number;
  objects: CustomObject[];
  resync_every_ms: number;
};

export type WorkClaim = {
  after?: number | null;
  all?: boolean;
  wait_ms?: number;
};

export type WorkerRejection = {
  gpus?: GpuRoom[];
  node: NodeId;
  rejection: Rejection;
};

export type Workload = {
  claimed?: Record<string, Record<string, never>>;
  created_by?: Principal | null;
  desired_replicas: number;
  disruption?: Disruption;
  failover?: FailoverPolicy;
  generation?: number;
  healthy?: RevisionId | null;
  id: WorkloadId;
  job?: JobRunId | null;
  name: string;
  project: ProjectId;
  remove_volumes?: boolean;
  replicas: Replica[];
  revision: RevisionId;
  schedule?: ScheduleState | null;
  script_host?: HostSettings | null;
  state: Lifecycle;
  system?: boolean;
  template_generation?: number;
  update?: UpdateSettings;
  update_status?: UpdateStatus | null;
};

export type WorkloadId = string;

export type WorkloadKind = "service" | "job" | "system";

export type WorkloadState = {
  kind: "pending";
} | {
  instance: InstanceId;
  kind: "bound";
} | {
  kind: "failed";
  reason: string;
} | {
  drain_timeout_ms: number;
  kind: "retiring";
  phase: RetirementPhase;
  remove: RequestId;
  stop: RequestId;
} | {
  kind: "deleting";
  remove: RequestId;
  stop: RequestId;
} | {
  kind: "removed";
};

export type WorkspaceAccess = "read_only" | "read_write";

export type WorkspaceAttachmentId = string;

export type WorkspaceGrantId = string;

export type WorkspaceId = string;

export type WorkspaceMount = {
  access: WorkspaceAccess;
  target: string;
  workspace: WorkspaceId;
};

export type WorkspaceMountRequest = {
  access?: WorkspaceAccess;
  target: string;
  workspace: string;
};

export type Writer = {
  kind: "operator";
} | {
  attempt: AttemptId;
  instance: InstanceId;
  kind: "attempt";
};
