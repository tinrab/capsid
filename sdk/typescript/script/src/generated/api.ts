// Written by the SDK's scripts/generate.ts from its schema/api.json; don't edit by hand.

export type Appended = {
  end: number;
  epoch: number;
  start: number;
  tail: number;
};

export type AttemptId = string;

export type Holder = {
  state: HolderState;
  writer: Writer;
};

export type HolderState = "running" | "stopped" | "unknown";

export type InstanceId = string;

export type SnapshotObject = {
  bucket: string;
  etag: string;
  key: string;
};

export type SnapshotRef = {
  digest: string;
  epoch: number;
  holder?: Writer | null;
  index: number;
  objects?: boolean;
  size_bytes: number;
};

export type Tail = {
  epoch: number;
  first: number;
  holder?: Holder | null;
  next: number;
  snapshot?: SnapshotRef | null;
};

export type Writer = {
  kind: "operator";
} | {
  attempt: AttemptId;
  instance: InstanceId;
  kind: "attempt";
};
