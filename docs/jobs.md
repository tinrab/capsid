# Finite jobs

Declare a command that should finish with `kind = "job"`:

```toml
name = "migration"
kind = "job"
image = "example/migration@sha256:REPLACE_WITH_MANIFEST_DIGEST"
command = ["migrate"]
egress = "none"

[resources]
cpu = 1
memory = "128MiB"
writable = "32MiB"

[job]
retry = "never"
max_attempts = 1
timeout_ms = 60000
```

Replace the image reference with an available image. Entrypoint, command,
environment, user, working directory, egress, resources, and existing named
volumes use the [workload definition](workloads.md) format.

```sh
cell deploy ./migration.toml
cell deploy ./migration.toml -d --json
cell workload inspect migration
cell workload wait migration
cell workload runs migration --json
```

Foreground deployment waits for the selected run's result. Detached deployment
returns after acceptance. Disconnecting the CLI does not cancel a job.
The CLI waits up to five minutes per invocation; a client timeout leaves the
accepted job running. Use `workload wait` to continue observing it.

`deploy --json` returns workload inspection with `job` for the current run and
`job_submission` for the run selected by that deployment receipt. `workload wait
--json` returns the selected run directly. Exit status is the application's code
or 128 plus its terminating signal. Cell returns 124 for an attempt timeout,
125 for launch/acquisition failure or an unknown outcome, and 130 for explicit
cancellation. Detached acceptance returns zero.

## Completion and reapply

A job keeps one retained instance, its pinned image, and its private writable
disk. A run has a separate UUID and a retained result. Equivalent deployment
does not execute a completed job again, reacquire a mutable image tag, or reset
its retry budget. Controller restart does not create a new operator run.

Use the instance UUID shown by inspection with ordinary `logs`, `attempts`,
`exec`, and `cp` commands. Historical attempt logs follow the existing
[retention limits](retention.md). Reading files from a stopped instance uses a
management VM. A new attempt waits for that helper to release storage.

Definitions are immutable in this delivery. Deploy a different workload name
for a new command or configuration. Service update and rollback commands do not
apply to jobs. `cell start INSTANCE` cannot bypass a job's result and retry
budget. Use explicit job retry instead.

## Retry policy

The default is one attempt without automatic retry. To retry known failures:

```toml
[job]
retry = "on-failure"
max_attempts = 3
backoff_ms = 1000
timeout_ms = 60000
```

`max_attempts` includes the first attempt and accepts 1 through 16.
`backoff_ms` accepts 100 through 60000 and defaults to 1000. The delay doubles
after each failure and stops increasing at 60000 ms. Optional `timeout_ms`
accepts 100 through 86400000. The clock starts when the controller observes
progress beyond worker preparation, including guest boot. Acquisition,
admission, disk preparation, and temporary network-authority waits consume
neither the execution deadline nor another application attempt. Inspection
reports these accepted attempts as `preparing`. An uncertain execution still
consumes an attempt and requires explicit acknowledgement before retry. The deadline
causes a stop using the normal grace period; it is not an instantaneous kill.
A timeout result requires confirmed VM termination.

Only confirmed failures select automatic retry. Success and cancellation never
do. Explicit startup rejections with `permission_denied`, `invalid_input`,
`conflict`, `not_found`, or `quota_exceeded` finish the run even with
`retry = "on-failure"`. Attempt, operation, and job inspection retain the failure
code when known. Temporary authority-session and capacity waits remain pending.
A new attempt requires actual termination of the previous VM, exclusive
disk ownership, completed management work, available history space, and resource
admission. Waiting for those conditions consumes no attempt. Private files and
named volumes survive retries. Applications must account for effects from prior
failed attempts. A known nonzero exit does not mean its writes were undone.

An explicit stop cancels further retries. Removal cancels pending acquisition
and removes the instance after cleanup, while retaining named volumes and run
records. A known result already recorded before removal remains available by
workload UUID. Removed declarations release their names.

## Explicit rerun and uncertainty

```sh
cell workload retry migration --request-id REQUEST_UUID
cell workload wait migration --run RUN_UUID --json
```

Retry creates a new run UUID with a fresh automatic-attempt budget. It retains
the original instance, pinned image, configuration, and writable disk. The job
must have a retained instance and a terminal or uncertain run. An acquisition
failure without an instance requires removal and a fresh declaration.

Repeat a mutation with the same request UUID after losing its response. The
receipt continues to identify its original run even after later explicit
reruns or name reuse. A fresh equivalent deployment observes the current run.
`workload wait --run` can inspect an earlier result without selecting or
launching it again.

If Cell loses an authoritative execution result, it records `unknown` and
launches nothing automatically. This remains true with `on-failure`. Inspect
the application state before deciding whether its effects may safely repeat:

```sh
cell workload retry migration --allow-unknown
```

The acknowledgement authorizes a new execution. It does not change the old
run's unknown result into a known exit. A VMM that loses its supervisor is
stopped at once, because nothing else enforces its network lifetime; its
writable disk is retained for inspection. The attempt history preserves the
uncertainty. This is not an exactly-once guarantee for
external effects.

## Current limits

Jobs have one retained instance. They run locally by default. Add placement to
the same definition to select an enrolled worker:

```toml
[placement]
mode = "cluster"

[placement.labels]
pool = "compute"
```

Run the worker with `cell worker --label pool=compute` and its usual state and
runtime options. The controller requires an online matching agent advertising
finite-job support. An older agent leaves the job visibly pending. Upgrade the
controller before upgrading agents.

Remote retries keep the original worker, instance, pinned image, and private disk.
They wait for that worker's termination proof and completion receipt. Another
available worker does not take over an uncertain job. A timeout while the agent
is disconnected remains unfinished until reconnection permits termination and
completion transfer. Controller outage can delay timeout enforcement.

After a remote attempt ends, `logs INSTANCE --attempt ATTEMPT_UUID` reads its
bounded controller tail. Application and serial output retain up to 64 KiB each
for the latest 128 remote attempt completions across the controller. Retained
output survives retry, workload removal, and controller projection recovery.
An unavailable or evicted remote tail produces an explicit error. An online agent
advertising `attachment_version = 1` also supports live logs and
[attempt-bound remote exec](exec.md#remote-workers). A worker advertising
`remote_copy_version = 1` supports [copy while the instance runs](copy.md#enrolled-workers).
A worker advertising `management_version = 1` also supports copy after a remote
job finishes, through a temporary management guest on that worker.

Remote history collection runs automatically on a capable agent. At the history
limit, the controller grants collection of old attempts while pinning the current
attempt and its disk predecessor. Files are removed before the controller drops
their history. Collection leaves 15 predecessors plus the current attempt, so
further retained starts can proceed. Private disk data and retained controller
log tails survive collection.

An older agent or a filesystem error can leave collection pending. Further starts
then wait without spending an attempt; stop and removal remain available. Upgrade
agents advertising no `scheduling.history_version` to enable collection. See
[remote history verification](../verification/remote-history.md).

Jobs do not support service restart
policies, publications, readiness checks, rolling updates, schedules, DAGs,
or parallel job replicas. Service policies supplied to a job
fail before acquisition. Named volumes use the existing exclusive attachment
rules for local jobs; cluster placement rejects local mounts. Dynamic sharing
remains future work.

The health endpoint advertises `job_version = 1`. Schema 16 introduced durable
job ownership; schema 17 places its retained allocation in a replica record.
Older controllers reject the upgraded database. Workload inspection uses the
current [workload capability and replica fields](workloads.md).
The health endpoint additionally advertises `remote_job_version = 1`. Controller
schema 28 retains remote attempt logs, and worker schema 17 requires their
completion transfer. See [remote job verification](../verification/remote-jobs.md).
