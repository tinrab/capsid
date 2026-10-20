# Worker management intent verification

This report records the earlier controller-30/worker-19 control-log increment.
The [worker runtime increment](worker-management-runtime.md) advances the worker
schema to 20 and connects helper boot and staged transfer. The subsequent
[public stopped-copy qualification](remote-stopped-copy.md) completes the route.
The unfinished integration described below is historical.

The development source now persists management ownership independently of an
application attempt. This is the command-log and database part of stopped copy
on enrolled workers. The worker actor, management assets, and transfer channel
are not connected yet. Current agents omit `management_version`, and the public
copy API continues rejecting stopped remote instances before accepting an upload.

Controller schema 30 retains the helper grant, action, fixed deadline, close
intent, first command sequence, and accepted worker facts. Worker schema 19
retains the accepted helper identity, staged receipt, lifecycle fact, and its
controller acknowledgement. These schema changes fence older readers. The
portable archive in `verification/remote-copy.md` remains at schemas 29 and 18;
this increment does not produce a new portable release.

## Ownership and ordering

Admission requires the selected application attempt to be stopped with worker
termination proof. It checks the authenticated report's node and management
capability, admits additional helper memory and scratch, and binds an upload in
the same accepted-history transaction. A replay retains the original helper ID
and deadline. Closing is irreversible. Expiry requests cleanup without inventing
proof that the helper has stopped.

New starts and removal remain blocked until the controller accepts helper
termination. The worker also refuses conflicting application commands and skips
application reconciliation while a helper has unproven termination. Management
facts do not change the application's entrypoint, attempt, or exit result.

A helper replaces the stopped application's reservation. It requires no extra
CPU and charges only additional memory, plus separate scratch storage. Memory
is released at termination; scratch and the helper slot stay reserved until
release. Ordinary placement includes both charges. At most two unreleased
helpers exist per worker, with one live helper per instance. Runtime image
variants stay pinned while those reservations exist.

The worker records a verified receipt before helper shutdown. A successful
cached upload requires matching termination proof without a cleanup error.
The exact cumulative terminal fact must be acknowledged before the worker
reports confirmation. Empty management fields preserve existing wire bytes and
command fingerprints. Retiring a released helper adds its ID to the shared
retired-attempt table, preventing reuse as either helper or application.

## Checks run

All 329 workspace tests pass, including 13 new tests using actual controller
accepted history and worker SQLite journals. They cover grant replay, immutable
close, malformed observation batches, missing termination proof, resource
admission and placement, receipt validation, exact acknowledgement, controller
projection reconstruction, worker reopen, missing projection refusal, scratch
slot replacement, and retired-ID fencing. Clippy passes with warnings denied.
The protocol table and Ruff checks pass.

The development executable additionally passes 17 native regression checks:

| Exercise                                                                                                             | Checks |
| -------------------------------------------------------------------------------------------------------------------- | -----: |
| Running worker copy, real older-agent upgrade, receipt replay, cancellation, and recovery                            |     10 |
| Standalone schema upgrade, running VM and data retention, SIGKILL, controller reconstruction, and real SSH selection |      7 |

The standalone migration starts the genuine preceding schema-29/18 executable,
then replaces it with the development executable. The enrolled-worker exercise
also upgrades an actual schema-18 agent while its original VM keeps running.
These checks use one Linux kernel with diagnostic unjailed Firecracker. They do
not exercise a stopped remote helper VM or qualify physical cross-host operation.

```text
development CLI SHA-256: b3dfffa54fe3a8b9e4f5bd5fd39cffa05866c80376ac1dc0380bc51b8f592f31
evidence: .artifacts/stopped-copy-intent/
```

`audit.py` in that directory verifies 284 source hashes, test and native reports,
the executable identity, all 31 recorded process identities having ended, and
removal of both temporary native roots. The evidence directory uses about
180 KiB and retains no duplicate guest inputs or release archive.

## Remaining integration

- Connect the worker runtime actor to the existing management scheduler. Recover
  and close abandoned helpers before releasing ownership, preserving proof
  before collecting recovery metadata.
- Transfer and verify the controller-selected management runtime using pinned
  prepared-image variants and grant-scoped artifact requests.
- Authorize management copy attachments by helper ID and action digest. Share
  the existing staged transfer protocol, then wait for actual termination and
  controller acknowledgement before reporting success.
- Qualify real stopped copy, disconnects, expiry, agent restart, lost replies,
  capacity, helper cleanup obstruction, and retained application state. Advertise
  `management_version = 1` only after this path works.

Released source grants and retired worker IDs are retained. This increment does
not establish constant database size over an unlimited number of operations.
