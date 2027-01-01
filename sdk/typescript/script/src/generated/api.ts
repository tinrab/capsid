// Written by the SDK's scripts/generate.ts from its schema/api.json; don't edit by hand.

export type Appended = {
  epoch: number;
  generation: number;
  index: number;
};

export type AttemptId = string;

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

export type Holder = {
  data?: string | null;
  state: HolderState;
  writer: Writer;
};

export type HolderState = "running" | "stopped" | "unknown";

export type InstanceId = string;

export type LedgerEnd = {
  index: number;
  successors?: number[];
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

export type LedgerShardState = "active" | "lost" | "removed";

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

export type Trimmed = {
  first: number;
  generation: number;
};

export type Writer = {
  kind: "operator";
} | {
  attempt: AttemptId;
  instance: InstanceId;
  kind: "attempt";
};
