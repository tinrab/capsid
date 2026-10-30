# Service-owned TCP publications

New declared services own their published host ports independently of their VM.
An independent publisher forwards each connection to one selected application
attempt over the existing guest forwarding protocol. Its listeners and streams
survive controller restart. Ordinary `cell run -p` instances continue to use
their VM supervisor for publication.

[Cluster services](ingress.md) use the same publisher and lifecycle contract.
Their application traffic crosses direct mTLS connections to private worker
listeners. The controller daemon carries route authority and metadata.

Explicit local [HTTP publications](workloads.md#serve-http-with-automatic-activation)
use the same independent publisher and attempt ownership. HTTP mode adds bounded
request admission and per-request routing, including activation at zero replicas.
The TCP behavior described below remains the default.

These listeners remain bound during [service updates and rollback](updates.md).
The publisher supports route sets with up to 16 targets. Service declarations
accept 0..16 desired replicas through `deploy` and `cell scale`. Scale-down
withdraws selected instances, waits for acknowledgement, drains their existing
connections, and confirms resource removal. Scale-to-zero retains the publisher
and declared host bindings.

## Ownership and lifecycle

The controller accepts the declaration before starting its publisher. All host
bindings must succeed before image acquisition or instance creation starts.
A foreign listener leaves the declaration pending and exposes the bind error
in workload inspection. The publisher retries once per second. Other
declarations continue to reconcile. Accepted work survives client disconnect.

The publisher reserves ports throughout the declaration's lifetime, including
while its instance is manually stopped, unready, or failed. Explicit start
selects the new attempt while preserving the same publisher. Remove the
declaration with `cell workload rm` to release its ports.

Removal persists a stop marker. The publisher closes its streams and listeners
before exiting. The controller waits for actual process termination and an
exclusive ownership lock before releasing the workload's name and reservation.
The lock also covers a bootstrap that has not yet published its PID. A bootstrap
that starts after removal sees the retained stop marker before binding.

Publisher loss closes its streams. The controller starts a replacement and
rebinds the ports without restarting the application. Another process can claim
a port during this gap; inspection then reports the bind error. Publisher
recovery does not preserve established connections across publisher death.

## Routing and readiness

Each target contains the revision, instance, and actual attempt UUID. On a route
change, the publisher verifies supervisor configuration and reads committed
launch ownership from the controller database. This needs no running controller
process. The tuple must identify the workload's revision launch and the
instance's current attempt. Supervisor configuration must identify this
workload as its publisher owner and contain the declared host bindings.
Management VMs and foreign revisions or instances are rejected.

The controller selects a running application after configured readiness succeeds.
Readiness loss withdraws new connections while established streams continue.
The guest independently checks readiness at each forwarding handshake, including
during controller outages. Logs, exec, and copy use their existing management
paths.

Routes carry monotonically increasing generations. Within a publisher lifetime,
an older generation or a different set at the same generation closes new
forwarding. A later valid selection restores forwarding. Invalid route data
rejects the whole selection. Targets must have distinct instance and attempt
identities; duplicate and oversized sets cannot acknowledge a generation.

Each listener selects targets in round-robin order, using each target's own
guest-port mapping. Empty sets retain listener ownership and reject new
forwarding while existing streams continue on their captured targets.

Each accepted connection captures one target. Its attempt count includes the
handshake and lasts until the relay finishes, so a later update can distinguish
old connections from connections to its replacement. Traffic is opaque TCP;
the publisher does not parse HTTP, terminate TLS, or retry application requests.

## Inspection and limits

`cell workload inspect NAME` includes `publication` for a new service with
published ports:

| Field                   | Meaning                                                                                                                        |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `bound`                 | The live publisher reports ownership of every declared host listener                                                           |
| `process`               | Current-boot publisher PID and start ticks, or `null` while recovering                                                         |
| `generation`            | Last acknowledged route generation; an error can invalidate membership                                                         |
| `targets`               | Complete acknowledged revision, instance, and attempt set                                                                      |
| `target`                | Derived compatibility field containing the sole target, or `null` for zero or multiple targets                                 |
| `connections`           | Active connections keyed by attempt UUID, including handshakes                                                                 |
| `error`                 | Bind, routing, or recovery diagnostic, or `null`                                                                               |
| `http`                  | HTTP limits, policy generation, waiting requests, active requests per attempt, and bounded failure counters, or absent for TCP |
| `sampled_at`            | Boot-relative time of the live publisher's last accounting sample, or absent while recovering                                  |
| `route_fencing_version` | Safe acknowledgement of captured handshakes; absent in older publishers                                                        |
| `route_set_version`     | Route-set capability of the actual live publisher; absent in older publishers                                                  |

A target is an acknowledged selection. Route-fencing capability 1 ensures that
the acknowledgement includes every captured old-target handshake. Older live
publishers without that capability keep serving but block candidate creation.
Guest readiness and connection success
still determine whether a new connection can reach the application.

Route-set capability 2 supports the complete membership and generation contract.
Rolling replacement waits for a bound publisher, no routing error, and an
acknowledgement of the current desired generation and every target. Scale-down
requires fenced withdrawal of its selected instances. Withdrawal can finish
while a recovering publisher cannot bind, provided it acknowledges the current
route without those instances. If no publisher is live, the persisted route
must exclude them and no unpublished bootstrap may own its lock. Draining counts
connections on retiring attempts. Connections to other serving attempts do not
delay their cleanup.

For TCP mode, the existing limits apply: 16 publications, 16 active forwarding workers, a
two-second handshake deadline, bounded relay buffers, and a five-minute idle
deadline. Each published service reserves 32 MiB of host memory in application,
builder, volume, and management admission. Deleting declarations retain that
reservation until their publisher terminates. The node accepts at most 128
active declarations.

HTTP mode reserves additional host memory for its configured aggregate body
budget, parser buffers, and bounded connection tasks. Its `connections` field
counts dispatched requests through the response body rather than idle HTTP
connections, so ordinary withdrawal and drain preserve active responses.

## Upgrade behavior

Existing declarations retain their VM-owned listeners. An upgrade does not move
an open socket between processes. Such declarations omit `publication` from
inspection and retain their existing stop/start behavior. Remove and redeploy
a declaration to select the new ownership model.

The controller schema guards the new ownership records against older daemons.
Schema 19 also prevents older controllers from changing route-set publisher
files. Existing independent publishers keep the version-1 single-target wire
format while they remain alive. A replacement publisher advertises capability 2
and uses version-2 routes and snapshots without restarting the VM. The controller
does not send route sets to a live publisher that lacks that capability.
The application guest and forwarding protocols are unchanged. Current versions
are generated in [the protocol table](versions.md). The acceptance driver
is test_service_publications.py.
See [verification](../verification/service-publications.md) for recorded results
and reproduction commands. [Route-set verification](../verification/route-sets.md)
records the wire compatibility and two-VM routing checks.
