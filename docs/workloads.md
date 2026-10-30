# Declarative services

`cell deploy` accepts a service or finite-job definition in a local TOML file. The client
parses and validates the file, then submits its values to the selected daemon.
The daemon never reads the client's file path.

Definitions use local execution by default. Add `[placement] mode = "cluster"`
for [service placement across enrolled workers](placement.md).

Services accept 0..16 desired replicas and explicit `never`, `on-failure`, and
`unless-stopped` restart policies. [HTTP and file readiness checks](readiness.md)
gate new published connections. [Updates and rollback](updates.md) replace
instances through immutable revisions. [Finite jobs](jobs.md) use `kind = "job"`
and have separate completion and retry semantics. Jobs require exactly one replica.
Unsupported fields and policies fail explicitly.

Local services and finite jobs can select a saved filesystem template with
`template = "python"` in place of `image`. Each accepted revision pins the
template's immutable ID before waiting for capacity. Set `resources.writable`
to the captured disk size. Every new replica receives an independent disk and
fresh guest identity. An ordinary restart retains that replica's disk and identity.

Template services use the same readiness, publications, updates, rollback, and
local autoscaling policies as image services. Remote template placement is
unsupported. Template deletion blocks new declarations while accepted revisions
retain their source for scaling, replacement, and rollback. Historical revisions
keep that source until workload removal and instance cleanup release ownership.
`cell template inspect` lists the blocking workloads, revisions, and instances.

New services keep [published ports](service-publications.md) independently of
their VM. Ports remain reserved during manual stop and retained start. A bind
conflict leaves the declaration pending, with the error visible in inspection,
before image acquisition or VM creation.

## Deploy a service

Save this definition as `web.toml`:

```toml
name = "web"
kind = "service"
image = "nginx:alpine"
replicas = 1
restart = "never"
publish = ["8080:80"]
egress = "none"

[resources]
cpu = 1
memory = "256MiB"
writable = "64MiB"
```

Run these commands against your daemon socket:

For a development build, replace `cell` with
`target/debug/cell --socket /path/to/api.sock`.

```sh
cell deploy ./web.toml
cell workload ls
cell workload inspect web
```

The initial deployment uses the existing image acquisition, preparation, and
instance launch path. It needs no `--prepared` manifest. `deploy` waits up to
five minutes for initial application launch, or returns a diagnostic for a
failed acquisition or launch. `--detach` returns the accepted declaration
immediately. Neither client timeout nor disconnect cancels accepted work.

With `[readiness]` configured, a synchronous deployment also waits for readiness
while the application is running. Failed checks keep the process available for
logs, exec, and copy. They do not trigger an application restart.

Use `--json` for structured output. Human-readable output prints the workload
identity, replica identities, and available instance UUIDs. The JSON inspection
includes the declaration, desired revision, and a `replicas` array containing
each replica's serving instance, candidate, and acquisition progress. Publication
ownership belongs to the declaration.

`workload.state.kind` is `active`, `deleting`, or `removed`.
`workload.desired_replicas` records the desired count.
Each entry in `workload.replicas` has its own durable ID, serving `revision`,
`run_request`, `state`, and optional `rollout`. The observation array at
`replicas` pairs those records with their instances and acquisition state.
`bound` means a replica has an instance. Read that instance's `observed` field
for its actual execution state; binding does not establish application health.

During an update, `workload.revision` and the top-level `revision` describe the
desired configuration. A replica retains its serving revision until promotion.
After a failed update, the desired revision and serving revision can differ.
For a single replica, top-level `instance`, `candidate`, and `acquisition` also
contain that replica's observations. These fields are empty for other counts.

`source` describes acquisition for the desired revision. Its `request_id` is
independent of every replica launch. `source.state.kind` is `deferred`, `queued`,
`acquiring`, `ready`, or `failed`. A ready source stores the selected
manifest and resolved process configuration in `source.state.resolved`.
For a filesystem template, `source.state.template` is its immutable UUID.
Changing a tag or local image alias cannot change that selection.
Each entry in `replicas` includes its serving revision's `source`, and
`cell workload revisions --json` includes the pinned source for every revision.

Image acquisition does not create a VM. Replica reconciliation owns creation,
including capacity and exclusive-volume checks. Cancelling a replica launch
keeps an acquired revision available for explicit rollback. Historical revisions
retain their image cache roots until declaration removal. Inspection's
`acquisition` fields now contain revision acquisition records rather than
ordinary `cell run` intents.

Use the instance UUID with ordinary commands:

```sh
cell logs INSTANCE_UUID
cell exec -it INSTANCE_UUID -- /bin/sh
cell cp ./config INSTANCE_UUID:/tmp/config
cell stop INSTANCE_UUID
cell start INSTANCE_UUID
```

With `never`, natural exits remain stopped. With an automatic policy, retries
retain the revision, image selection, instance ID, and disks while allocating new
attempts. Manual stop suppresses automatic retry for every policy, and reapplying
the declaration does not clear suspension. Explicit `start` retains the instance
disk and resumes the policy. See [automatic restart](restart.md) for unknown
outcomes, timing, capacity, and inspection.

## Definition fields

| Field                                      | Meaning and default                                                                                                                                                                                                                                   |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`                                     | Required, 1 to 63 letters, digits, hyphens, or underscores; UUIDs are reserved for identity selectors                                                                                                                                                 |
| `kind`                                     | Required; `"service"`                                                                                                                                                                                                                                 |
| `image`                                    | Required local image name or registry reference                                                                                                                                                                                                       |
| `replicas`                                 | Service: 0..16, default 1. Job: exactly 1. Exclusive named volumes: at most 1.                                                                                                                                                                        |
| `autoscale`                                | Optional local service connection policy, disabled by default; see [local autoscaling](#autoscale-a-local-service)                                                                                                                                    |
| `restart`                                  | `"never"` by default, or explicit `"on-failure"` and `"unless-stopped"`                                                                                                                                                                               |
| `pull`                                     | `"missing"` or `"never"`, as with `cell run --pull`                                                                                                                                                                                                   |
| `command`                                  | Argument array overriding the image command; empty uses image defaults                                                                                                                                                                                |
| `entrypoint`                               | Optional executable override; `""` clears the image entrypoint                                                                                                                                                                                        |
| `environment`                              | Table of environment overrides                                                                                                                                                                                                                        |
| `working_directory`, `user`, `stop_signal` | Optional image-local process overrides, using ordinary run semantics                                                                                                                                                                                  |
| `publish`                                  | Array using `run -p` syntax; addresses bind on the daemon's host and default to loopback                                                                                                                                                              |
| `egress`                                   | `"public"` by default, or `"none"`; this declaration ignores the invoking client's `CELL_EGRESS`                                                                                                                                                      |
| `resources.cpu`                            | `1`, constrained by ordinary VM admission                                                                                                                                                                                                             |
| `resources.memory`                         | `"512MiB"`, constrained by ordinary VM admission                                                                                                                                                                                                      |
| `resources.writable`                       | `"2048MiB"`, constrained by ordinary private disk admission                                                                                                                                                                                           |
| `update`                                   | Replacement strategy and startup/drain deadlines; see [updates and rollback](updates.md)                                                                                                                                                              |
| `mounts`                                   | Array of existing named-volume selections, shown below                                                                                                                                                                                                |
| `ledgers`                                  | Array of `{ name, access }` bindings (`"read"` or `"append"`) to existing ledgers, reachable from the guest through its local socket at `/run/cell/cell.sock` (`/v1/ledgers/...`); see `examples/ledgers/` and its `cell.py` client                   |
| `children`                                 | Optional `{ max, cpu, memory, images }` budget for children the guest starts through its local socket (`POST /v1/children`); children may bind only this workload's ledgers, reach no further, and end when it does; see [the guest socket](guest.md) |
| `events`                                   | `false` by default; `true` creates the ledger `NAME-events`, where the controller records revision changes, rollout phases, and which instance each replica runs, keeping the newest 1000 entries                                                     |

Resource quantities use integral `MiB`, `GiB`, or `TiB`, subject to the existing
resource limits. Parsed quantities, default values, environment table ordering,
and equivalent publication spellings are normalized before comparison.
Comments and TOML field order do not change the definition. Files larger than
64 KiB and unknown fields are rejected before submission.

Create a named volume separately, then append a mount:

```toml
[[mounts]]
volume = "database"
target = "/data"
read_only = false
```

The daemon pins the volume UUID when accepting the declaration. Renaming or
reusing a volume name cannot redirect that revision. A declaration blocks volume
deletion until declaration removal completes, including before image acquisition
and after acquisition failure. Volume inspection lists these owners in
`workloads`. Existing exclusive attachment rules still apply.
Historical revisions retain their pinned volume identities until declaration
removal so an explicit rollback cannot select a reused name.

## Scale a service

```sh
cell scale web --replicas 3
cell scale web --replicas 0
cell scale web --replicas 2 --detach --request-id UUID
```

A count change preserves the template revision and healthy existing instances.
New replicas consume that revision's pinned image. Scaling does not refresh a
registry tag or replace a manually stopped replica. Finite jobs use explicit
retry instead of scaling. Exclusive named volumes permit at most one replica,
including read-only attachments under the current volume contract.

Scale-down withdraws selected instances from new routing and waits for publisher
acknowledgement. Existing connections drain until they close or the configured
`update.drain_timeout_ms` expires. The clock starts after acknowledgement and
survives controller recovery. Instance resources remain owned until actual VM
termination and cleanup finish. Admission waits appear in `replica.blocked`.

Scale-to-zero retains the declaration, listener, revision history, and image and
volume pins. A new declaration with zero replicas defers image acquisition.
After acquisition succeeds, its pinned image survives zero, pruning, and later
scale-up. Scale-up creates fresh replica and instance identities.

`workload.generation` changes with desired count or template changes.
`workload.template_generation` changes only for template replacement or explicit
rollback. Each replica records its serving template generation. A count change
does not retry a failed template rollout. Updates create at most one replacement
candidate across the service. Rollback retains the current desired count.

A submission receipt contains the accepted revision, count, desired generation,
and template generation. Retrying a historical request returns that selection
without changing current intent. For services without an autoscaling policy, a
fresh `deploy` makes the file's count authoritative again. An unchanged
autoscaling policy retains its current desired count and pause state.
Client timeout and disconnect do not cancel reconciliation.

[Scaling acceptance](../verification/scaling-qualification.md) records the exercised
workflows, including all 16 supported replicas and count changes during updates.
The same commands work through an existing SSH context, for example
`cell --context vps scale web --replicas 3`. The declaration file stays on the
invoking machine. Published ports bind on the server.

## Autoscale a local service

To enable automatic scaling for a local service with managed TCP publications
and no exclusive storage, add this policy to its declaration. Keep the initial
`replicas` value within the configured bounds.

```toml
[autoscale]
min_replicas = 1
max_replicas = 2
scale_up_window_ms = 5000
scale_down_window_ms = 60000
cooldown_ms = 15000

[autoscale.source]
kind = "connections"
upper_connections = 8
lower_connections = 2
```

The controller adds one replica after connections per ready serving replica
stay above the upper threshold for the scale-up window. It removes one after
demand stays below the lower threshold for the longer scale-down window.
Readiness, admission, and draining use the ordinary service lifecycle.

This metric counts open TCP connections through service-owned listeners.
Idle keep-alive connections and WebSockets count too. It does not measure
requests, CPU usage, or traffic through direct instance attachments.
Missing, stale, or incomplete observations hold the current desired count.
Pending replicas, manual instance suspension, and unresolved rollouts also
prevent further automatic decisions.

Use these commands to inspect or transfer count ownership:

```sh
cell workload inspect web
cell workload autoscale pause web --json
cell workload autoscale resume web --json
```

Inspection includes `autoscale.policy`, `mode`, `progress`, the latest complete
`demand`, its serving attempt identities, `sample_age_ms`, the current observation `window`,
and `last_decision`. Each accepted decision has a durable request identity.
Pause and resume accept `--request-id` for retries.

A fresh `cell scale` pauses the policy, even if the count is unchanged or zero.
Resume requires the count to be inside the policy bounds. Replaying an older
scale or ownership request does not override a later operator action.

Reapplying an unchanged policy preserves its current count and pause state.
Replacing or removing a policy applies the declaration's initial count.
Replacement preserves an existing pause; explicit rollback pauses the policy.
Count changes preserve the application's revision and pinned image selection.
After daemon restart, accepted decisions recover and new decisions require
fresh observations and a new stabilization window.

Connection-based scaling requires at least one replica. Queue-based scaling can
select zero when an independent coordinator reports demand. HTTP publications can
also report demand at zero. All sources use the existing
service replica limit. Finite jobs, cluster placement, and exclusive storage
are unsupported. Machine provisioning remains separate work.

## Serve HTTP with automatic activation

To hold incoming requests while a local service wakes, add an explicit `http`
table and select the `http` autoscale source. Set the declaration's initial
`replicas = 0`. Keep its ordinary source, command, readiness, and `publish` fields.

```toml
[http]
max_connections = 64
max_waiting = 32
max_active = 16
header_bytes = 16384
body_bytes = 1048576
buffer_bytes = 8388608
header_timeout_ms = 10000
body_timeout_ms = 30000
activation_timeout_ms = 60000
upstream_timeout_ms = 30000
response_timeout_ms = 300000

[autoscale]
min_replicas = 0
max_replicas = 2
scale_up_window_ms = 1000
scale_down_window_ms = 60000
cooldown_ms = 15000

[autoscale.source]
kind = "http"
concurrency_per_replica = 4
```

These HTTP values are the defaults. Declaring `[http]` applies HTTP/1.1 to every
publication of this service. Bindings must use loopback, and placement must be
local. Image and filesystem-template sources use the same lifecycle. Omit the
autoscale policy to serve a fixed replica count through HTTP. HTTP mode and its
limits remain fixed for the declaration's lifetime. Remove and redeploy to change
them. Application revisions and request-concurrency policy can still change.

Use automatic retirement only when useful application work ends with its HTTP
requests. Background work needs its own lifecycle and demand source.

The independent publisher admits requests and reports waiting and active counts.
The controller records scaling decisions and launches workers. A first request
waits for readiness, then dispatches once. Further requests can scale the service
toward its concurrency target. Idle keep-alive connections and internal readiness
probes do not count as requests. Missing or stale publisher observations hold the
desired count. A controller restart requires fresh observations before another
automatic decision, while the publisher can continue forwarding ready traffic.

Waiting requests select a ready revision at dispatch. An update accepted while
asleep therefore supplies the next request's revision. After dispatch, a request
keeps its selected attempt through updates, rollback, and withdrawal. Responses
stream with backpressure and remain active until their body finishes or their
deadline expires. HTTP drain time allows at least the configured upstream and
response deadlines, even when the ordinary update drain setting is shorter.
Final retirement confirms process termination and disk cleanup before sleep.

Each admitted request reserves `body_bytes` from the aggregate `buffer_bytes`
budget until its response ends. Request trailers retain their declared fields.
Response trailers forward when the client negotiates `TE: trailers`.
Request trailers have a header-size limit
and reject fields that would change routing or framing. The memory budget can limit admission before
`max_waiting` is reached. Bodies, including chunked uploads, must fit their limit
before dispatch. Header buffers, bounded connection tasks, and body reservations
contribute to host admission. Active upstreams have a separate `max_active` limit.

HTTP admission returns 429 when its waiting queue or body reservation budget is
full. Oversized bodies return 413, body receipt timeout returns 408, and waiting
or upstream-header timeout returns 504. Paused zero returns 503. An upstream
failure before response headers returns 502.
After response headers, a failure or response deadline closes the stream.
Exhausting the connection limit closes the new connection. Malformed framing and
oversized headers follow the HTTP parser's rejection rules.

Manual scale-to-zero pauses automatic activation and makes new requests
unavailable. Resume explicitly with `cell workload autoscale resume NAME --json`
and wait for inspection to acknowledge `publication.http.accepting = true`.
Template deletion and cache pruning preserve accepted revision sources until
their owners release them. Removal fences activation and closes outstanding
clients before releasing the publisher and its listener.

Inspection exposes `publication.http` limits, policy generation, waiting count,
active requests per attempt, bounded failure counters, and the failed stage's I/O
category. The publisher sample time is available as `publication.sampled_at`. Autoscale inspection
includes sample age, the last accepted decision, and `http_lifecycle` for sleep,
wake, drain, and operator pause. Request bodies and credentials are not recorded
in these diagnostics.

Waiting requests live in publisher memory. Publisher death closes clients and
loses that queue. Its replacement retains ordinary workload intent and can serve
new requests without restarting a ready worker. Cell never automatically replays
a request after forwarding begins. A lost response leaves the application's
outcome uncertain, so applications own idempotency for external side effects.

HTTP/1.0, HTTP/2, HTTP/3, CONNECT, and protocol upgrades are unsupported. TLS,
WebSockets, public gateways, remote activation, and durable HTTP queues remain
separate features. Existing TCP and application queue publications retain their
own contracts.

## Autoscale application queue workers

A local worker service can select application queue demand instead of TCP
connections. Queue workers need no published application port. The application
owns its queue, task delivery, retries, and task side effects.

```toml
[autoscale]
min_replicas = 1
max_replicas = 2
scale_up_window_ms = 5000
scale_down_window_ms = 60000
cooldown_ms = 15000

[autoscale.source]
kind = "queue"
capacity_per_replica = 1
report_ttl_ms = 5000
idle_timeout_ms = 30000
```

### Sleep and wake queue workers

Set `min_replicas = 0` in a queue policy to enable automatic sleep. Set the root
`replicas = 0` to deploy without a worker. The default minimum remains one.
Connection policies require a positive minimum.

Keep the application coordinator outside the worker service. While no workers
exist, report an empty `workers` list, zero `active` tasks, and the actual queued
count. Fresh queued demand activates one replica through the usual observation
window and cooldown. Further demand can scale the service up to its policy limit.
Missing, expired, or incomplete reports hold the current intent.

The final worker must stop claiming work, acknowledge idle, and appear idle in a
fresh report before automatic retirement. New demand during quiescence cancels
retirement through the existing acknowledgement protocol. Demand arriving during
termination waits for cleanup before another activation. Collect results before
acknowledging idle because ordinary service retirement removes the replica disk.

Inspection's `autoscale.queue_lifecycle.kind` distinguishes `asleep`, `waking`,
`running`, `quiescing`, `cancelling`, `retiring`, `paused`, `removing`, and `removed`.
`asleep` requires completed replica and historical-launch cleanup. A desired zero
alone does not prove sleep. Observation waits remain in `autoscale.progress`,
sample age and cooldown fields, and per-replica `blocked` reasons. Activation
decisions retain their request ID, accepted count, and original launch identity.

Sleeping services retain their accepted source and rollback history. Updates
accepted at zero select the next activation's revision. A template's deletion
intent blocks new consumers while accepted revisions can still wake from their
pin. Image acquisition stays deferred for a never-started image revision, then
later activations reuse its resolved selection. A new replica receives a fresh
disk and identity rather than restoring a retired worker's state.

A manual `cell scale workers --replicas 0` pauses automatic scaling. Queue reports
cannot override that choice. Resume explicitly, then renew reporter registration
under the current policy generation before reporting again. Rollback also retains
its existing manual ownership semantics. Removal permanently fences activation.
Publications retain their listeners at zero with the existing empty-route behavior.
Incoming connections do not wake workers or enter a request buffer.

### Report queue demand

Cell calculates `ceil((queued + active) / capacity_per_replica)`, clamps the
result to policy bounds, and changes the count by at most one per decision.
Queued tasks are waiting work. Active tasks are claimed work and must equal
the sum of per-worker activity. With capacity one, an empty queue and two busy
workers still require two replicas. Oldest waiting task age is informational.

Use one trusted coordinator as the authoritative reporter. These operations
use the selected daemon's authenticated management access, including SSH
contexts. Reporter identities are ownership fences, not separate credentials.

```sh
cell workload autoscale queue control workers registration.json
cell workload autoscale queue report workers report.json
cell workload autoscale queue inspect workers
cell workload inspect workers
```

All queue commands emit JSON. A file argument of `-` reads standard input.
Control files contain a stable `request_id` and an `operation`, for example:

```json
{
  "request_id": "52b2d114-fbd1-45ca-b929-b007b870bdb0",
  "operation": {
    "kind": "register",
    "reporter": "16ba37a6-2621-48ae-971c-6d9f51a2fdf8"
  }
}
```

Registration returns an `authority` containing the reporter, a controller-created
epoch, and the policy generation. Include that authority in every report.
Reports contain an increasing `sequence`, `queued`, `active`,
`oldest_waiting_ms`, and `workers`. Set oldest age to `null` exactly when queued
count is zero. Each worker contains a `target` with `revision`, `instance`, and
`attempt`, plus its `active` count. Include every ready worker, even idle ones.
Get these identities from workload inspection and pin dispatch to the attempt.

Retry an identical report with the same sequence. The retry preserves its
original receipt time. A higher sequence is a new observation. Conflicting or
reordered reports, duplicate workers, stale attempts, inconsistent totals, and
activity above per-worker capacity are rejected. Incomplete worker coverage
holds scaling. Expired reports and reports from a previous daemon also hold
the count until a new sequence supplies fresh data.

For replacement, send `replace` with the exact `expected` authority and a new
`reporter` UUID. For revocation, send `revoke` with the `expected` authority.
Both require any outstanding retirement to finish or cancel first. Pause,
resume, and policy replacement change policy ownership. Replace the reporter
registration under the current generation before reporting again.

### Cooperate with idle retirement

Inspection exposes one retained `retirement` operation. When its phase becomes
`quiescing`, stop dispatching or claiming new tasks for its exact target.
Finish or return all work already held by that attempt, then send a control
operation with `kind = "acknowledge_idle"`, its `authority`, the `retirement`
ID, and the exact `target`. Keep reporting current activity while waiting.

An idle acknowledgement promises that the attempt holds no work and cannot
claim more. Cell also requires a fresh complete demand report before committing
scale-down. It retires the acknowledged attempt, even when the normal scale
operation would have selected another replica. TCP drain deadlines never
authorize stopping a busy worker during the idle handshake.

An idle-wait timeout, increased demand, or an operator change can move the
operation to `cancelling`. Keep the claim barrier until the coordinator sends
`acknowledge_cancellation` with the original authority, retirement ID, and
target. Resume dispatch only if that exact attempt remains current, running,
and ready. An operator can request cancellation explicitly with `cancel` and
the retirement ID. Accepted termination cannot be cancelled.

Daemon restart retains the operation and claim barrier. Recover that operation
before choosing another worker. After policy removal, the queue inspection
command still exposes retained cancellation state. Confirmed termination of
the selected attempt also resolves its barrier. Manual scale and removal keep
their ordinary operator-requested termination behavior.

The coordinator must implement this contract. Cell cannot infer application
completion from a zero activity metric or promise exactly-once effects on an
external database. Run the small reference workflow with
`just test-queue-autoscale --diagnostic-unjailed --report-dir REPORT_DIR`.

## Reapply and recovery

An unchanged parsed definition shares the current workload, revision, replica
identities, and instances. This holds for concurrent submissions with different
request IDs. Reapply does not refresh a mutable image tag. The revision's durable acquisition record resolves and pins image content.

Use `--request-id UUID` when retrying a specific mutation. Workload request IDs
have their own namespace and cannot be reused for a different declaration or
workload action. A lost response can be retried after daemon restart. A previous
deployment request still selects its original workload after removal and name
reuse. It cannot create or modify the replacement.

Changed definitions create one candidate while retaining the serving selection.
Configured readiness gates promotion, and acknowledged traffic switching precedes
draining and removal of the previous instance. See [updates and rollback](updates.md)
for capacity waits, deadlines, historical receipts, manual stop, and explicit
stop-before-start for services using exclusive local volumes. Host binding
changes still require removal and redeployment.

Failed initial acquisition retains an inspectable declaration and its volume pins.
Instance restart policy starts after instance creation and does not repeatedly
acquire failed input. Remove the declaration before retrying it as a fresh
deployment. A failed update retains the previous serving selection and its
failure diagnostic instead of replacing a healthy service.

## Remove a declaration

```sh
cell workload rm web
```

Removal persists its intent and fences pending replica launches in one transaction.
It also cancels pending run intents retained from older controllers. Removal
prevents instance creation, or stops and removes an existing instance. Named volumes
remain. Once instance cleanup and service publisher termination are confirmed, the declaration
releases its name and volume pins. UUID tombstones remain inspectable and protect
old deployment and removal retries from a later use of the name.

Starting an instance whose declaration is being removed fails. Direct removal
of an instance does not remove its declaration; use `workload rm` to release the
declaration and its volume references. Shared image acquisition and conversion
jobs may complete after cancellation; ordinary cache ownership and pruning rules
still govern those artifacts.

The controller accepts at most 128 retained declarations, including failed and
deleting declarations. Removed tombstones do not consume that capacity.

Controller schema 20 adds count reconciliation and generation-based receipts to
uniform replica ownership and revision-owned acquisition.
Migration preserves serving and candidate launch IDs, manual stops, publication
ownership, jobs, and mutation receipts. Existing instance records seed pinned
image selections, and pending acquisitions retain their original child identities.
The migration commits with the schema change in one transaction. Workload and
update capabilities are version 4. The CLI rejects incompatible daemons before mutation.
Older controllers reject the upgraded database. The worker journal and guest
protocols are unchanged. See [workload verification](../verification/workloads.md)
for real-VM checks and interruption coverage.

Current controller and worker schema versions are listed in [protocol versions](versions.md).
