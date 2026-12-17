pub const SOCKET: &str = "/run/capsid/capsid.sock";

macro_rules! loopback_port {
    () => {
        7377
    };
}

pub const LOOPBACK: &str = concat!("127.0.0.1:", loopback_port!());

pub const LOOPBACK_PORT: u16 = loopback_port!();

pub const PATH_PREFIX: &str = "/v1";

pub const REQUEST_HEADER: &str = "x-capsid-request-id";

// A ledger snapshot's index and digest, beside its bytes.
pub const SNAPSHOT_INDEX_HEADER: &str = "x-capsid-snapshot-index";

pub const SNAPSHOT_DIGEST_HEADER: &str = "x-capsid-snapshot-digest";

pub const MAX_CONNECTIONS: usize = 64;

// A script host sends each commit of a durable's database here, and the
// worker answers once the commit is durable.
pub const STORAGE_COMMITS_PATH: &str = "/storage/commits";

// A script host reads a durable's database file under this path, by class and
// key, when it first opens the durable.
pub const STORAGE_OBJECTS_PATH: &str = "/storage/objects";

// What the worker keeps of one object: its size, version, and alarm.
pub const STORAGE_OBJECT_STATES_PATH: &str = "/storage/object-states";

// A script host lists the alarms of a shard it took here, from the worker's
// index, so that it schedules them without opening every object.
pub const STORAGE_ALARMS_PATH: &str = "/storage/alarms";

// The guest agent of a durable sandbox learns its key, class, and shard
// here, once the worker knows the sandbox as the key's.
pub const STORAGE_SEAT_PATH: &str = "/storage/seat";

// The guest agent of a durable sandbox reads its key's database here, after
// the worker claimed the key at the replicas.
pub const STORAGE_DATABASE_PATH: &str = "/storage/database";

// The guest agent of a durable sandbox asks its worker to deliver its due
// alarm to the class port here, in turn with the sandbox's requests.
pub const STORAGE_ALARM_PATH: &str = "/storage/alarm";

// What the guest agent serves the application itself instead of passing it
// to the worker: SQL and key-value storage, and the alarm.
pub const STORAGE_SQL_PATH: &str = "/storage/sql";

pub const STORAGE_KV_PATH: &str = "/storage/kv";

pub const ALARM_PATH: &str = "/alarm";

// The sandbox's own lifecycle, which the agent serves as well: the events of
// its sleeps, wakes, and forks, and the hold that keeps it awake.
pub const SELF_EVENTS_PATH: &str = "/self/events";

pub const SELF_HOLD_PATH: &str = "/self/hold";

// The environment of a durable sandbox names its class and key, which tells
// its guest agent to open the key's storage as it starts.
pub const DURABLE_CLASS_VARIABLE: &str = "CAPSID_DURABLE_CLASS";

pub const DURABLE_KEY_VARIABLE: &str = "CAPSID_DURABLE_KEY";

// The path on a durable sandbox's class port that its alarm reaches.
pub const ALARM_DELIVERY_PATH: &str = "/__capsid/alarm";

// A script host sends a request to an object whose shard another host owns
// under this path, by class and key, followed by the object's own path.
pub const DURABLES_PATH: &str = "/durables";
