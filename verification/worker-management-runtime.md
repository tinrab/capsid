# Worker management runtime verification

This report records the internal runtime increment. The subsequent
[public stopped-copy qualification](remote-stopped-copy.md) connects the CLI
and scoped artifact delivery, and enables management capability advertisement.
The disabled public route described below is historical.

The enrolled-worker actor now boots accepted management guests, runs the shared
staged copy protocol, records verified receipts before shutdown, and waits for
controller acknowledgement of termination before reporting success. The worker
attachment handler can select this role without granting application exec.

The public stopped-copy route remains disabled. Agents omit
`management_version`; the controller still rejects stopped remote copy before
accepting an upload. Controller attachment creation and grant-scoped delivery of
management image variants remain the next integration work. The native runtime
fixture supplies a verified variant in the worker cache and explicitly enables
its internal source grant, rather than exercising that unfinished public path.

## Ownership and recovery

The existing management scheduler accepts the controller's helper ID and fixed
deadline. It publishes recovery metadata and a durable worker launch marker
before invoking a launcher. The worker uses pinned runtime assets, the existing
private disk, no public egress or published ports, and the file-management guest
role. It never requests the application's entrypoint.

Worker schema 20 preserves launch ownership. The preceding schema-19 control-log
implementation had no launcher. Migration initializes missing markers and
preserves existing flags. Older executables are fenced
from opening schema 20, preventing an older serializer from dropping the launch
marker. A missing marker in a current projection is refused before migration.
Controller schema 30 and the management wire protocol remain unchanged.

On restart, a never-launched grant can terminate without booting a guest. A
launched helper whose recovery metadata is missing remains fenced. Restoring
that metadata permits recovery to stop the original VM and retain proof before
collecting its job. The application attempt and result remain independent.

Body cancellation stops the helper promptly. Scratch collection waits until the
blocking transfer body has dropped its snapshots. A cancelled HTTP task cannot
silently detach a blocking copy: cancellation wakes its bounded stream and asks
the actor to stop the guest. Ordinary placement and final worker admission retain
scratch charges until release, while helper memory is released at termination.

Graceful actor shutdown cancels bodies and stops helpers before exiting, while
retaining incomplete cleanup obligations. A filesystem error during one helper's
collection does not prevent polling the other helper or reconciling application
intent. Unknown resource accounting blocks new admission.

Standalone and worker management use the same staged transfer implementation.
The standalone adapter retains its existing control operations. Management
channels require their own advertised capability and an accepted grant; an
application or historical-log capability cannot authorize a helper channel.

## Checks run

All 337 workspace tests pass, with the KVM-only runtime fixture excluded from
ordinary test runs. New checks cover startup recovery, contradictory execution
files, lost launch metadata, cancelled activation, schema migration and refusal,
management channel authorization, and filtering tickets from older agents.
Clippy passes with warnings denied. Formatting, the generated protocol table,
and Ruff checks pass.

The real-KVM fixture separately passes six checks:

1. A helper boots with the current pinned runtime for an application using an
   older runtime, and rejects direct application exec.
2. A staged binary upload waits for actual helper termination and the exact
   controller acknowledgement before returning success. Restart stays blocked
   while that acknowledgement is withheld.
3. Restarted application execution reads the uploaded bytes. Its launch counter
   proves that management did not run the entrypoint, and its disk inode persists.
4. Interrupting the worker actor leaves the original helper VM running. Removing
   its job metadata makes restart refuse ownership; restoring metadata lets
   recovery terminate that same VM and release the grant.
5. Cancellation stops the actual VM while a cleanup obstruction preserves the
   ownership fence. Removing the obstruction permits termination proof, while
   a live body still prevents scratch collection.
6. Graceful actor shutdown cancels a live body and terminates its helper before
   exiting; restart then finishes collection.

The same development executable additionally passes all 12 standalone file-copy
checks and all ten running enrolled-worker copy checks. These include stopped
standalone copy, converted nonroot images, genuine older-agent upgrade, upload
receipt replay, reconstruction, backpressure, and revocation. Together, the
three exercises contain 28 native checks.

```text
development CLI SHA-256: f055bb5e94991c65e5c9262f11754d7268eb450b9c9c72ddc6bb85874c5d3306
evidence: .artifacts/worker-management-runtime/
controller schema: 30
worker schema:     20
```

`audit.py` verifies 288 source hashes, the executable and reports, all 29 recorded
qualification process identities having ended, and removal of the native roots
and temporary guest inputs. The older local driver records no PID identities;
its successful teardown is supplemented by independent scans for its temporary
root prefix and same-user process command lines. No matching roots or processes
remain. The evidence directory uses about 208 KiB after removing 248 MiB of
temporary packaged inputs. No new portable archive is produced by this increment.

Two failed fixture trials are retained as logs and reports. They exposed a
cross-filesystem hard-link assumption in the fixture and an application-counter
check that needed explicit process readiness and BusyBox applets. Both trial
roots were removed after checking their owned process identities. The final
acceptance run uses the corrected fixture.

These exercises use one Linux kernel and diagnostic unjailed Firecracker. They
do not qualify the public stopped remote-copy endpoint, grant-scoped artifact
delivery, full agent-process fault recovery for that endpoint, or physical
cross-host operation.
