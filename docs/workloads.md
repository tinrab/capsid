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
`acquiring`, `ready`, or `failed`. A ready source stores the selected OCI
manifest and resolved process configuration in `source.state.resolved`.
Changing a tag or local image alias cannot change that selection.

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

| Field | Meaning and default |
| --- | --- |
| `name` | Required, 1 to 63 letters, digits, hyphens, or underscores; UUIDs are reserved for identity selectors |
| `kind` | Required; `"service"` |
| `image` | Required local image name or registry reference |
| `replicas` | Service: 0..16, default 1. Job: exactly 1. Exclusive named volumes: at most 1. |
| `autoscale` | Optional local service connection policy, disabled by default; see [local autoscaling](#autoscale-a-local-service) |
| `restart` | `"never"` by default, or explicit `"on-failure"` and `"unless-stopped"` |
| `pull` | `"missing"` or `"never"`, as with `cell run --pull` |
| `command` | Argument array overriding the image command; empty uses image defaults |
| `entrypoint` | Optional executable override; `""` clears the image entrypoint |
| `environment` | Table of environment overrides |
| `working_directory`, `user`, `stop_signal` | Optional image-local process overrides, using ordinary run semantics |
| `publish` | Array using `run -p` syntax; addresses bind on the daemon's host and default to loopback |
| `egress` | `"public"` by default, or `"none"`; this declaration ignores the invoking client's `CELL_EGRESS` |
| `resources.cpu` | `1`, constrained by ordinary VM admission |
| `resources.memory` | `"512MiB"`, constrained by ordinary VM admission |
| `resources.writable` | `"2048MiB"`, constrained by ordinary private disk admission |
| `update` | Replacement strategy and startup/drain deadlines; see [updates and rollback](updates.md) |
| `mounts` | Array of existing named-volume selections, shown below |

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
upper_connections = 8
lower_connections = 2
scale_up_window_ms = 5000
scale_down_window_ms = 60000
cooldown_ms = 15000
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

Automatic scaling requires at least one replica and supports the existing
service replica limit. Finite jobs, cluster placement, and exclusive storage
are unsupported. Automatic scale-to-zero and machine provisioning remain
separate work.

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
