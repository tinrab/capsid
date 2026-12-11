pub const SOCKET: &str = "/run/capsid/capsid.sock";

pub const LOOPBACK: &str = "127.0.0.1:7377";

pub const PATH_PREFIX: &str = "/v1";

pub const REQUEST_HEADER: &str = "x-capsid-request-id";

pub const LEASE_HEADER: &str = "x-capsid-lease";

pub const MAX_CONNECTIONS: usize = 64;

// A script host sends each commit of a durable's database here, and the
// worker answers once the commit is durable.
pub const STORAGE_COMMITS_PATH: &str = "/storage/commits";

// A script host reads a durable's database file under this path, by class and
// key, when it first opens the durable.
pub const STORAGE_OBJECTS_PATH: &str = "/storage/objects";

// A script host lists the alarms of a shard it took here, from the worker's
// index, so that it schedules them without opening every object.
pub const STORAGE_ALARMS_PATH: &str = "/storage/alarms";

// A script host sends a request to an object whose shard another host owns
// under this path, by class and key, followed by the object's own path.
pub const DURABLES_PATH: &str = "/durables";
