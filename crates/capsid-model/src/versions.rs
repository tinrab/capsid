pub const CLUSTER_PROTOCOL: u32 = 16;

pub const STATE_RECORD: u32 = 9;

// Checkpoint manifests, whose files are sealed.
pub const CHECKPOINT: u32 = 11;

pub const DOCTOR_REPORT: u32 = 1;

pub const ARTIFACT_CACHE: u32 = 2;

pub const STORE_SCHEMA: u32 = 47;

// The manifests of prepared images: a VM's kernel and disks, and a
// container's archive.
pub const PREPARED_IMAGE: u32 = 5;

pub const CONTAINER_IMAGE: u32 = 4;

pub const PREPARATION_STORAGE: u32 = 2;

pub const PREPARATION_GUARD: u32 = 2;

pub const DISK_RECORD: u32 = 2;

// The records of the controllers' replicated log, apart from the changesets
// inside them, which `STORE_SCHEMA` covers.
pub const RAFT_LOG: u32 = 3;

// A ledger replica's chunk files and snapshots on a worker.
pub const SEGMENT_LOG: u32 = 2;

// The database files of durable objects on a worker.
pub const DURABLE_STORAGE: u32 = 2;

// What `capsid install` records of a host in `/etc/capsid/host.json`.
pub const HOST_RECORD: u32 = 2;
