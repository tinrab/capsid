// Written by scripts/generate.ts from schema/api.json; don't edit by hand.

export type Access = "read_only" | "read_write";

export type Access2 = "read" | "append";

export type Access3 = "read" | "write";

export type Access4 = "encrypt" | "all";

export type Access5 = "trust" | "issue";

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

export type ApplyObject = {
  if_revision?: number | null;
  request_id: RequestId;
  spec: unknown;
};

export type Artifact = {
  digest: ContentDigest;
  size_bytes: number;
};

export type Attachment = {
  allow?: ServicePort[];
  callers?: Caller[];
  http?: HttpRule[];
  network: NetworkId;
  provide?: ServicePort[];
};

export type Attempt = {
  id: AttemptId;
  instance: InstanceId;
  observed: ObservedState;
};

export type AttemptId = string;

export type AuthorityId = string;

export type BackupId = string;

export type Binding = {
  access: Access2;
  ledger?: LedgerId | null;
  name: string;
};

export type Binding2 = {
  access: Access3;
  bucket?: BucketId | null;
  name: string;
};

export type Binding3 = {
  access?: Access4;
  name: string;
};

export type Binding4 = {
  access?: Access5;
  name: string;
};

export type Blocked = {
  reason: string;
  workers?: WorkerRejection[];
};

export type BucketId = string;

export type Budget = {
  amount: number;
  measure: Measure;
  overrun?: Overrun;
  period: Period;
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
  waiting?: Waiting2 | null;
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

export type Caller = string;

export type CancelRequest = {
  calls: CallId[];
};

export type Category = "not_found" | "conflict" | "precondition_failed" | "busy" | "quota_exceeded" | "storage_full" | "invalid_input" | "permission_denied" | "unauthenticated" | "timed_out" | "unsupported" | "internal";

export type CertificateFile = {
  ca: string;
  lifetime_seconds?: number | null;
  name: string;
  names: string[];
};

export type Change = "created" | "updated" | "removed";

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
  project: ProjectId;
  purpose?: Purpose;
  replica?: ReplicaOf | null;
  restores: AttemptId[];
  shared?: boolean;
  source_attempt: AttemptId;
  state: CheckpointState;
  volumes?: Spec[];
};

export type CheckpointCreateRequest = {
  instance: string;
  keep_running?: boolean;
  name?: string | null;
  request_id: RequestId;
};

export type CheckpointId = string;

export type CheckpointState = {
  kind: "creating";
} | {
  kind: "captured";
} | {
  kind: "ready";
} | {
  attempt: AttemptId;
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

export type ChildBudget = {
  images: string[];
  max: number;
  memory_mib: number;
  vcpus: number;
};

export type Compatibility = {
  architecture: string;
  cpu_digest: ContentDigest;
  firecracker: Artifact;
  kernel: string;
  uid: number;
};

export type Completion = {
  application_end: number;
  attempt: Attempt;
  serial_end: number;
};

export type Concurrency = "skip" | "queue" | "replace";

export type Content = {
  manifest: ContentDigest;
  mib: number;
  number: number;
};

export type Content2 = {
  inline: string;
} | {
  file: ContentDigest;
} | {
  parts: ContentDigest[];
};

export type ContentDigest = string;

export type Control = {
  consecutive: number;
  phase: Phase;
  restarts: number;
};

export type Copied = {
  node: NodeId;
  whole?: boolean;
};

export type CreateRequest = {
  request_id: RequestId;
  spec: InstanceSpec;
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

export type DatasetId = string;

export type Decision = {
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

export type Delivery = {
  credentials?: Record<string, CredentialBinding>;
  environment?: Record<string, SecretBinding>;
  files?: Record<string, SecretBinding>;
};

export type Delivery2 = {
  certificate?: boolean;
  certificates?: CertificateFile[];
  tokens?: TokenFile[];
};

export type Delivery3 = {
  after: number;
  held_until: number;
  holder?: AttemptId | null;
};

export type DeployRequest = {
  lease_ms?: number | null;
  spec: Spec2;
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
  phase: Phase4;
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
  outcome: Outcome;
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

export type EgressPolicy = ("none" | "public") | {
  restricted: PolicyReference;
} | {
  brokered: PolicyReference;
};

export type Entry = {
  gid: number;
  kind: EntryKind;
  lossy?: boolean;
  mode: number;
  modified_ms: number;
  name: string;
  size: number;
  target?: string | null;
  uid: number;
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

export type EventKind = "instance" | "workload" | "job_run" | "run" | "volume" | "durable" | "durable_shard" | "ledger_segment" | "job_group" | "function" | "pool" | "route" | "gpu" | "budget" | "admission" | "object" | "fault";

export type ExecOverrides = {
  environment?: Record<string, string>;
  user?: string | null;
  working_directory?: string | null;
};

export type ExecRequest = {
  argv: string[];
  bundles?: Mount[];
  expected_attempt?: AttemptId | null;
  overrides?: ExecOverrides;
  request_id: RequestId;
};

export type ExecSessionRequest = {
  argv: string[];
  expected_attempt?: AttemptId | null;
  initial_size?: Size | null;
  options: Options;
  overrides?: ExecOverrides;
  request_id: RequestId;
};

export type ExecState = {
  kind: "running";
} | {
  kind: "exited";
  outcome: ExitOutcome;
  stderr: string;
  stdout: string;
  truncated: boolean;
} | {
  kind: "unknown";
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

export type FailureBody = {
  failure: Category;
  reason: string;
};

export type FaultId = string;

export type Filesystem = "ext4" | "ext4_quota";

export type ForkRequest = {
  names: string[];
  network?: string | null;
  placement?: Rules | null;
  request_id: RequestId;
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
  schedule?: State2 | null;
  shared?: boolean;
  state: State;
  warm: number;
};

export type FunctionId = string;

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

export type GuestResult = {
  kind: "capabilities";
  workspace_mounts: boolean;
} | {
  kind: "checkpoint";
  status: Status2;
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
  kind: "exec_session";
  version: number;
} | {
  kind: "state";
  state: GuestState;
} | {
  busy: boolean;
  kind: "activity";
} | {
  kind: "exec";
  state: ExecState;
} | {
  bytes: string;
  kind: "logs";
  next_offset: number;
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
  phase: Phase3;
} | {
  application_ready: boolean;
  kind: "running";
  pid: number;
  readiness?: Status | null;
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

export type Handover = {
  answered?: boolean;
  deadline: number;
  reason: StopReason;
};

export type HostSettings = {
  egress?: EgressPolicy;
  max_replicas?: number;
  memory_mib?: number;
  replicas?: number;
  runtime?: Runtime;
  vcpus?: number;
};

export type HttpRule = {
  callers?: Caller[];
  headers?: Record<string, string>;
  methods?: string[];
  path: string;
  service: ServicePort;
  upgrade?: boolean;
};

export type IdempotentRequest = {
  request_id: RequestId;
};

export type InitStep = {
  argv: string[];
  environment?: Record<string, string>;
  name: string;
  timeout_ms?: number | null;
  user?: string | null;
  working_directory?: string | null;
};

export type Instance = {
  arrived?: boolean;
  attempt: AttemptId;
  completion?: Completion | null;
  created_by?: Principal | null;
  creation_input?: NamedCreation | null;
  desired: DesiredState;
  fault?: InstanceFault | null;
  gpu_kind?: string | null;
  handover?: Handover | null;
  id: InstanceId;
  job_group?: JobGroupId | null;
  lifetime_ends?: number | null;
  network_mib: number;
  observed: ObservedState;
  operation: OperationId;
  previous_attempt?: AttemptId | null;
  project: ProjectId;
  pruned_attempts?: number;
  publisher?: WorkloadId | null;
  replaced_by?: InstanceId | null;
  restart?: Control;
  saves?: Saves;
  script_host?: boolean;
  sleep?: Sleep | null;
  sleep_error?: string | null;
  spec: InstanceSpec;
  startup_workspaces?: RequiredMount[];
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
  buckets?: Binding2[];
  bundles?: Mount[];
  ca?: Binding4[];
  children?: ChildBudget | null;
  datasets?: Mount2[];
  durables?: string[];
  egress?: EgressPolicy;
  environment: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: Delivery2;
  image: ContentDigest;
  image_mib?: number;
  kms?: Binding3[];
  ledgers?: Binding[];
  lifetime_ms?: number | null;
  mounts?: VolumeMount[];
  name: string;
  placement?: Rules;
  preemptible?: boolean;
  priority?: Priority;
  private_network?: Attachment | null;
  process?: ProcessSettings;
  published_ports?: PublishedPort[];
  resources: Resources;
  restart?: Policy;
  runtime?: Runtime;
  secrets?: Delivery;
  sleep_after_ms?: number | null;
  standby?: Standby;
  standby_every_ms?: number | null;
  tags?: Labels;
  workspaces?: WorkspaceMount[];
};

export type JobGroupId = string;

export type KeptPart = {
  digest: ContentDigest;
};

export type Kind = {
  created_at: number;
  delivery?: Delivery3 | null;
  id: KindId;
  name: string;
  project: ProjectId;
  spec: KindSpec;
};

export type KindId = string;

export type KindSpec = {
  resync_every_ms?: number | null;
  schema: unknown;
  script?: string | null;
  workload?: string | null;
};

export type Labels = Record<string, string>;

export type Lease = {
  expires_at: number;
  length_ms: number;
};

export type LedgerId = string;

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

export type Manifest = {
  application: Artifact;
  compatibility: Compatibility;
  id: CheckpointId;
  instance: InstanceId;
  kernel: Artifact;
  left_volumes?: Modified[];
  machine_state: Artifact;
  memory: Artifact;
  mode: RuntimeMode;
  private_disk: Artifact;
  project: ProjectId;
  runtime: Artifact;
  source_attempt: AttemptId;
  spec: InstanceSpec;
  version: number;
  volumes?: Artifact[];
};

export type Measure = string;

export type Meter = "vcpu_seconds" | "memory_mib_seconds" | "gpu_seconds" | "instance_seconds" | "disk_mib_seconds" | "snapshot_mib_seconds" | "dataset_mib_seconds" | "script_invocations" | "script_cpu_ms" | "function_calls" | "route_requests" | "route_mib" | "durable_mib_seconds" | "durable_requests" | "ledger_mib_seconds" | "ledger_append_mib" | "ledger_appends" | "bucket_mib_seconds" | "bucket_writes";

export type Modified = {
  nanoseconds: number;
  seconds: number;
};

export type Money = string;

export type Mount = {
  bundle: ContentDigest;
  target: string;
};

export type Mount2 = {
  dataset: string;
  pinned?: Pinned | null;
  target: string;
  version?: Selected;
  writable?: boolean;
};

export type Mount3 = {
  access: Access;
  attachment: WorkspaceAttachmentId;
  generation: number;
  grant: WorkspaceGrantId;
  target: string;
  user: string;
};

export type MountState = "mounting" | "mounted" | "busy" | "detaching" | "failed" | "detached";

export type MountStatus = {
  binding: Mount3;
  message?: string | null;
  state: MountState;
};

export type MoveReason = "assign" | "rebalance" | "failover" | "drain";

export type NamedCreation = {
  manifest: ContentDigest;
  run: RunSpec;
};

export type NetworkId = string;

export type NewCall = {
  id: CallId;
  input: Payload;
  parameters?: Record<string, string>;
  stream?: boolean;
};

export type NodeId = string;

export type Object = {
  id: string;
  kind: ObjectKind;
};

export type ObjectKind = "cluster" | "project" | "instance" | "workload" | "job_group" | "pool" | "function" | "durable" | "script" | "hook" | "kind" | "object" | "volume" | "backup" | "checkpoint" | "image" | "artifact" | "bundle" | "network" | "route" | "api_key" | "ledger" | "bucket" | "dataset" | "workspace" | "secret" | "kms" | "ca" | "egress" | "fault" | "token" | "oidc" | "session" | "access" | "role" | "activity" | "usage" | "metrics" | "profile" | "restriction";

export type ObjectTarget = {
  kind: ObjectKind;
  name?: string | null;
};

export type ObservedState = {
  kind: "pending";
  reason?: PendingReason | null;
  stage: StartupStage;
} | {
  application_ready: boolean;
  kind: "running";
  readiness?: Status | null;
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
  request: RequestId;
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
  stdin: boolean;
  tty: boolean;
};

export type Outcome = {
  decision: Decision;
  hook: string;
  project: string;
};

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
  parts?: ContentDigest[];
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

export type PendingReason = "cpu_capacity" | "memory_capacity" | "gpu_capacity" | "gpu_unusable" | "disk_capacity" | "reservations_unavailable" | "resource_capacity" | "authority_unavailable" | "fetching_image" | "fetching_bundle" | "fetching_dataset" | "preparation_unavailable" | "checkpoint_key" | "volume_key";

export type Period = "day" | "month";

export type Phase = {
  kind: "disabled";
} | {
  kind: "watching";
  running_since?: number | null;
} | {
  kind: "backoff";
  plan: Plan;
  waiting?: Waiting | null;
} | {
  kind: "suspended";
} | {
  kind: "finished";
} | {
  kind: "blocked";
  reason: string;
};

export type Phase2 = "preparing" | "quiesced" | "bound" | "running";

export type Phase3 = "init" | "sidecars";

export type Phase4 = "preparing" | "starting" | "switching" | "draining" | "retiring" | "aborting" | "succeeded" | "failed";

export type Pinned = {
  content?: Content | null;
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

export type Policy = "never" | "on_failure" | "unless_stopped";

export type PolicyReference = {
  id: string;
  revision: number;
};

export type Preference = {
  labels: Labels;
  weight: number;
};

export type PreparationId = string;

export type Principal = {
  kind: "root";
} | {
  id: TokenId;
  kind: "token";
  name: string;
} | {
  instance: InstanceId;
  kind: "guest";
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

export type ProcessSettings = {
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

export type PublishedPort = string;

export type PullPolicy = "missing" | "never";

export type Purpose = "kept" | "sleep" | "idle" | "move" | "save";

export type PutFinalizer = {
  held: boolean;
  name: string;
};

export type PutKind = {
  spec: KindSpec;
};

export type PutStatus = {
  if_revision?: number | null;
  status: unknown;
};

export type Quota = {
  api_keys?: number | null;
  bucket_mib?: number | null;
  buckets?: number | null;
  budgets?: Budget[];
  dataset_mib?: number | null;
  datasets?: number | null;
  disk_mib?: number | null;
  durable_classes?: number | null;
  durable_mib?: number | null;
  functions?: number | null;
  gpu_kinds?: Record<string, number>;
  gpus?: number | null;
  instances?: number | null;
  job_groups?: number | null;
  ledger_mib?: number | null;
  ledgers?: number | null;
  log_mib?: number | null;
  memory_mib?: number | null;
  networks?: number | null;
  pools?: number | null;
  projects?: number | null;
  requests_per_minute?: number | null;
  routes?: number | null;
  scripts?: number | null;
  sessions?: number | null;
  snapshot_mib?: number | null;
  token_requests_per_minute?: number | null;
  tokens?: number | null;
  vcpus?: number | null;
  workloads?: number | null;
  workspaces?: number | null;
};

export type RegistryReference = string;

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
  kind: "restricted_egress";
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

export type RemoveObject = {
  force?: boolean;
};

export type ReplicaId = string;

export type ReplicaOf = {
  ordinal: number;
  workload: WorkloadId;
};

export type Request = {
  count?: number;
  kinds?: string[];
  memory_mib?: number;
};

export type RequestId = string;

export type RequiredMount = {
  access: Access;
  attachment: WorkspaceAttachmentId;
  target: string;
};

export type Resource = "instances" | "cpu" | "memory" | "disk" | "gpus";

export type Resources = {
  gpu?: Request | null;
  memory_mib?: number;
  shm_mib?: number | null;
  vcpus?: number;
  writable_mib?: number;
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
    instance_memory_mib?: number;
    instance_priority?: number;
    instance_vcpus?: number;
    instance_writable_mib?: number;
    job_attempts?: number;
    job_timeout_ms?: number;
    ledger_append_rate?: number;
    ledger_batch_kib?: number;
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

export type RevisionId = string;

export type RevokeRequest = {
  object: ObjectTarget;
  role: string;
  subject: SubjectTarget;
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
  manifest: ContentDigest;
  spec: InstanceSpec;
} | {
  kind: "registry";
  pull_request: RequestId;
  reference: RegistryReference;
} | {
  kind: "preparation";
  preparation: PreparationId;
};

export type RunSpec = {
  argv?: string[];
  auto_remove?: boolean;
  buckets?: Binding2[];
  bundles?: Mount[];
  ca?: Binding4[];
  children?: ChildBudget | null;
  datasets?: Mount2[];
  durables?: string[];
  egress?: EgressPolicy;
  entrypoint?: string | null;
  environment?: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: Delivery2;
  image: string;
  init?: InitStep[];
  kms?: Binding3[];
  ledgers?: Binding[];
  lifetime_ms?: number | null;
  liveness?: Probe | null;
  mounts?: VolumeMountRequest[];
  name: string;
  placement?: Rules;
  pre_stop?: string[];
  preemptible?: boolean;
  priority?: Priority;
  private_network?: Attachment | null;
  published_ports?: PublishedPort[];
  pull_policy?: PullPolicy;
  readiness?: Probe | null;
  resources?: Resources;
  restart?: Policy;
  runtime?: Runtime;
  secrets?: Delivery;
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

export type RunStage = "capacity" | "quota" | "queued" | "resolving" | "transferring" | "preparing";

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

export type Save = {
  checkpoint: CheckpointId;
  node: NodeId;
  taken_at: number;
};

export type Saves = {
  due?: number | null;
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

export type ScriptId = string;

export type SecretBinding = string;

export type SegmentReason = "assign" | "failover" | "drain" | "replace" | "forget" | "fault";

export type Selected = number | string;

export type ServicePort = string;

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
  signal: number;
};

export type SessionRejection = "unknown" | "busy" | "offset_ahead";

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

export type SleepReason = "idle" | "requested" | "moving";

export type Spec = {
  filesystem?: Filesystem;
  gid: number;
  name: string;
  runtime?: Runtime;
  size_mib: number;
  uid: number;
};

export type Spec2 = {
  argv?: string[];
  buckets?: Binding2[];
  bundles?: Mount[];
  ca?: Binding4[];
  calls_per_sandbox?: number;
  children?: ChildBudget | null;
  datasets?: Mount2[];
  durables?: string[];
  egress?: EgressPolicy;
  entrypoint?: string | null;
  environment?: Record<string, string>;
  events?: EventKind[];
  exposed_ports?: number[];
  functions?: string[];
  identity?: Delivery2;
  idle_ms?: number;
  image: string;
  init?: InitStep[];
  kms?: Binding3[];
  ledgers?: Binding[];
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
  private_network?: Attachment | null;
  published_ports?: PublishedPort[];
  pull_policy?: PullPolicy;
  readiness?: Probe | null;
  resources?: Resources;
  restart?: Policy;
  retries?: number;
  reuse?: boolean;
  runtime?: Runtime;
  schedule?: Schedule | null;
  secrets?: Delivery;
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

export type Standby = "none" | "asleep" | "always";

export type StartupStage = "admission" | "preparation" | "boot" | "workspaces" | "credentials" | "init" | "sidecars" | "application";

export type State = "active" | "removing" | "removed";

export type State2 = {
  blocked?: string | null;
  last_slot: number;
  next_slot?: number | null;
  pending?: boolean;
  skipped?: number;
  started?: number;
};

export type Status = {
  failures: number;
  last_result?: CheckResult | null;
  ready: boolean;
  successes: number;
};

export type Status2 = {
  attempt: AttemptId;
  checkpoint: CheckpointId;
  phase: Phase2;
  source_attempt: AttemptId;
  version: number;
};

export type StopReason = "retire" | "update" | "drain" | "move";

export type Stored = {
  content: Content2;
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
  at: number;
  reason?: string | null;
  stopped: InstanceId[];
  until?: number | null;
};

export type Times = {
  accessed_ms: number;
  modified_ms: number;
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
  lifetime_seconds?: number | null;
  name: string;
};

export type TokenId = string;

export type Total = {
  cost?: Money | null;
  hour?: number | null;
  meter: Meter;
  milli: number;
  name?: string | null;
  project: ProjectId;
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

export type Waiting = {
  kind: "history";
} | {
  kind: "termination";
} | {
  kind: "capacity";
  reason: string;
};

export type Waiting2 = {
  kind: "sleep";
  name: string;
  until: number;
} | {
  kind: "message";
  name: string;
  until: number;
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

export type WorkloadId = string;

export type WorkspaceAttachmentId = string;

export type WorkspaceGrantId = string;

export type WorkspaceId = string;

export type WorkspaceMount = {
  access: Access;
  target: string;
  workspace: WorkspaceId;
};

export type WorkspaceMountRequest = {
  access?: Access;
  target: string;
  workspace: string;
};
