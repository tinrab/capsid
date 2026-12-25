// Written by `cargo xtask api-schema` from the model; don't edit by hand.

export const GUEST_SOCKET = "/run/capsid/capsid.sock";
export const REQUEST_HEADER = "x-capsid-request-id";
export const TCP_PROTOCOL = "capsid-tcp-v1";
export const MAX_FILE_PIECE_BYTES = 1048576;
export const MAX_PAYLOAD_BYTES = 1048576;
export const MAX_PAYLOAD_PARTS = 100;
export const MAX_WORK_WAIT_MS = 10000;
export const BUCKET_METADATA_PREFIX = "x-capsid-meta-";
export const LEDGER_ENTRIES_TYPE = "application/x-capsid-entries";
export const SNAPSHOT_OBJECTS_TYPE = "application/x-capsid-snapshot-objects";
export const SNAPSHOT_INDEX_HEADER = "x-capsid-snapshot-index";
export const SNAPSHOT_DIGEST_HEADER = "x-capsid-snapshot-digest";
export const MAX_LEDGER_WAIT_MS = 30000;
export const API_VERSION = 3;
export const GUEST_PROTOCOL_VERSION = 14;
export const EXEC_PROTOCOL = "capsid-exec-v1";
export const VERSION_HEADER = "x-capsid-api";
export const PROJECT_HEADER = "x-capsid-project";
export const NEXT_HEADER = "x-capsid-next";
export const FOLLOWER_HEADER = "x-capsid-follower";
export const LEADER_NODE_HEADER = "x-capsid-leader-node";
export const MAX_FRAME_BYTES = 65536;
export const SESSION_CHUNK_BYTES = 4096;
