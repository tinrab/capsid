pub const CLUSTER_PROTOCOL: u32 = 20;

pub const STATE_RECORD: u32 = 12;

// Checkpoint manifests, whose files are sealed.
pub const CHECKPOINT: u32 = 13;

pub const DOCTOR_REPORT: u32 = 1;

// The blobs on a host, and what a worker made of an image.
pub const ARTIFACT_CACHE: u32 = 3;

pub const STORE_SCHEMA: u32 = 51;

pub const DISK_RECORD: u32 = 2;

// The records of the controllers' replicated log, apart from the changesets
// inside them, which `STORE_SCHEMA` covers.
pub const RAFT_LOG: u32 = 3;

// A ledger replica's chunk files and snapshots on a worker.
pub const SEGMENT_LOG: u32 = 3;

// The database files of durable objects on a worker.
pub const DURABLE_STORAGE: u32 = 3;

// The objects of a cluster's backups in a bucket outside it.
pub const OFFSITE: u32 = 2;

// What `capsid install` records of a host in `/etc/capsid/host.json`.
pub const HOST_RECORD: u32 = 2;
