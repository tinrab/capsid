pub const CLUSTER_PROTOCOL: u32 = 4;

pub const STATE_RECORD: u32 = 3;

// Checkpoint manifests, whose files are sealed.
pub const CHECKPOINT: u32 = 6;

pub const DOCTOR_REPORT: u32 = 1;

pub const ARTIFACT_CACHE: u32 = 1;

pub const STORE_SCHEMA: u32 = 35;

pub const PREPARATION_STORAGE: u32 = 1;

pub const PREPARATION_GUARD: u32 = 1;

pub const DISK_RECORD: u32 = 1;

// The records of the controllers' replicated log, apart from the changesets
// inside them, which `STORE_SCHEMA` covers.
pub const RAFT_LOG: u32 = 1;

// A ledger replica's chunk files and snapshots on a worker.
pub const SEGMENT_LOG: u32 = 1;

// The database files of durable objects on a worker.
pub const DURABLE_STORAGE: u32 = 1;

// What `capsid install` records of a host in `/etc/capsid/host.json`.
pub const HOST_RECORD: u32 = 1;
