# Written by `cargo xtask api-schema` from the model; don't edit by hand.

GUEST_SOCKET = "/run/capsid/capsid.sock"
REQUEST_HEADER = "x-capsid-request-id"
TCP_PROTOCOL = "capsid-tcp-v1"
MAX_FILE_PIECE_BYTES = 1048576
MAX_PAYLOAD_BYTES = 1048576
MAX_PAYLOAD_PARTS = 100
MAX_WORK_WAIT_MS = 10000
BUCKET_METADATA_PREFIX = "x-capsid-meta-"
LEDGER_ENTRIES_TYPE = "application/x-capsid-entries"
SNAPSHOT_OBJECTS_TYPE = "application/x-capsid-snapshot-objects"
SNAPSHOT_INDEX_HEADER = "x-capsid-snapshot-index"
SNAPSHOT_DIGEST_HEADER = "x-capsid-snapshot-digest"
MAX_LEDGER_WAIT_MS = 30000
MAX_BUNDLE_BYTES = 67108864
MAX_BUNDLE_ENTRIES = 4096
MAX_BATCH = 256
MAX_BATCH_BYTES = 1310720
MAX_STEP_BYTES = 1048576
MAX_SLEEP_MS = 2592000000
MAX_DURABLE_CLASS_NAME = 50
DURABLE_METHOD_HEADER = "x-capsid-durable-method"
DURABLE_FAILURE_HEADER = "x-capsid-durable-failure"
DURABLE_KEY_VARIABLE = "CAPSID_DURABLE_KEY"
ALARM_DELIVERY_PATH = "/__capsid/alarm"
