use std::net::{Ipv4Addr, SocketAddrV4};

pub const SOCKET: &str = "/run/capsid/capsid.sock";

pub const LOOPBACK: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7377);

pub const PATH_PREFIX: &str = "/v1";

// Where a sandbox reaches the project API, below `PATH_PREFIX`.
pub const API_PATH: &str = "/api";

pub const REQUEST_HEADER: &str = "x-capsid-request-id";

// A ledger snapshot's index and digest, beside its bytes.
pub const SNAPSHOT_INDEX_HEADER: &str = "x-capsid-snapshot-index";

pub const SNAPSHOT_DIGEST_HEADER: &str = "x-capsid-snapshot-digest";

// The connections to the guest API that the agent serves at once, as many as
// the gateway takes from a script host.
pub const MAX_CONNECTIONS: usize = 256;

// Says that a client which closes its side of the connection left, rather than
// having sent its whole request, so the agent closes the host's side too. A
// script host sends it: it cancels requests that a silent upstream holds.
pub const HANGUP_HEADER: &str = "x-capsid-hangup";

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

// The answer to a `stopping` event, which the guest gateway takes to the
// controller: the stop it announced goes on.
pub const SELF_STOP_PATH: &str = "/self/stop";

// The environment of a durable sandbox names its class and key, which tells
// its guest agent to open the key's storage as it starts.
pub const DURABLE_CLASS_VARIABLE: &str = "CAPSID_DURABLE_CLASS";

pub const DURABLE_KEY_VARIABLE: &str = "CAPSID_DURABLE_KEY";

// The path on a durable sandbox's class port that its alarm reaches.
pub const ALARM_DELIVERY_PATH: &str = "/__capsid/alarm";

// A script host sends a request to an object whose shard another host owns
// under this path, by class and key, followed by the object's own path.
pub const DURABLES_PATH: &str = "/durables";
