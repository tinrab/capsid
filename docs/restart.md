# Automatic instance restart

Select a restart policy when creating an instance:

```sh
cell run -d --name web --restart unless-stopped IMAGE
cell inspect web
cell attempts web
```

Use `restart = "unless-stopped"` or `restart = "on-failure"` in a service TOML
definition for the same behavior through `cell deploy`. The default is `never`
for both ordinary runs and declared services.

| Policy           | Behavior                                                                                                         |
| ---------------- | ---------------------------------------------------------------------------------------------------------------- |
| `never`          | Keep the terminal attempt without automatically starting another                                                 |
| `on-failure`     | Retry confirmed nonzero exits, signals, and startup failures; finish after exit zero; block on an unknown result |
| `unless-stopped` | Retry terminal outcomes, including uncertainty after fencing, until an explicit stop or removal                  |

The policy applies after instance creation. It does not repeatedly acquire an
image after an acquisition failure. The existing bounded pull and conversion
operations handle acquisition; a failed creation request needs a new explicit
request.

`--rm` cannot be combined with a policy other than `never`. Both the CLI and API
reject that combination before image acquisition or artifact upload.

Policies also apply on enrolled workers, including to a sandbox's children
there. A retry runs on the same worker after it reports the previous VM ended,
and waits while that worker is unavailable, draining, or full. Moving a service
to another worker is [failover](failure.md), not restart.

## Stop and resume

```sh
cell stop web
cell start web
```

Stop records manual suspension in the same transaction as its lifecycle intent.
It suppresses retries even when the application already exited or a backoff
deadline is pending. Suspension survives controller recovery and is independent
of the host boot identity. Reapplying the same service definition does not clear
it. Explicit start clears suspension and resets consecutive backoff.

Retrying an old operator stop request returns its original operation. It cannot
suspend a later explicit start. Internal policy operations have a distinct
recorded source; their IDs cannot be reused as new operator mutation IDs.

Remove an ordinary instance with stop followed by `rm`, or remove a declaration
with `workload rm`. Declaration removal atomically suppresses its child's restart
policy before asynchronous teardown, including when the VM is already stopped.
Named volumes remain until explicitly deleted.

## Backoff and capacity

Delays are 1, 2, 4, 8, 16, 32, then at most 60 seconds. Sixty seconds of observed
continuous running reset the consecutive count. The lifetime count of committed
automatic starts remains available.

Deadlines use the monotonic host boot clock. Wall-clock changes do not affect
them. Controller restart preserves the original deadline and request IDs.
A deadline from another boot is rebased once using its recorded delay.

An elapsed deadline does not bypass admission or fencing. A retry waits for the
old supervisor and VMM to terminate, management guests to release the instance,
and node memory reservations and disk headroom to permit another start. Capacity
pressure retains one retry plan rather than creating failed attempt records.
Each committed start is charged to the current reconciliation's reservation
budget before another retry can be admitted.

`cell inspect` exposes immutable policy in `spec.restart` and mutable progress in
`restart`. Legacy and default `never` instances omit those default fields.

| Control field                    | Meaning                                                                                      |
| -------------------------------- | -------------------------------------------------------------------------------------------- |
| `restarts`                       | Committed automatic starts, excluding manual starts                                          |
| `consecutive`                    | Restart decisions since stable running or explicit start                                     |
| `phase.kind`                     | `watching`, `backoff`, `suspended`, `finished`, or `blocked`                                 |
| `phase.plan`                     | Prior attempt, original result, stable child request IDs, delay, and deadline during backoff |
| `phase.waiting`                  | Current `termination`, `management`, or `capacity` condition, when present                   |
| `phase.waiting.kind = "history"` | Old history must be collected before another attempt can be allocated                        |
| `phase.reason`                   | Diagnostic when policy requires operator action                                              |

## Unknown outcomes and retained data

`on-failure` does not turn an unobserved result into a confirmed failure. It
blocks until an operator acts. `unless-stopped` explicitly permits another
execution after uncertainty. It can quiesce a surviving owned VMM, then waits
for actual termination before starting a replacement. An unresolved process
creation window keeps storage fenced until the backend can establish that
execution ended.

When an unknown execution is quiesced, its original uncertain observation stays
in attempt history. A later actual exit result takes precedence. A retry never
implies the preceding application had no side effects.

Every attempt retains the instance ID, resolved image, process configuration,
private filesystem, and named-volume IDs. Retries do not refresh mutable image
tags. A missing retained disk blocks restart instead of becoming an empty
filesystem.

An initial admission failure is different: it occurs before allocation. If no
preceding attempt could have allocated storage, a retry or explicit start can
allocate the first disk. Once storage may have existed, the retained-disk
requirement applies to all later attempts.

## Output and compatibility

Foreground `run` observes its originally selected attempt and returns that
attempt's actual result. An enabled policy can continue after that foreground
command returns. Use detached mode for a continuing service. Logs and attached
start commands remain scoped to their selected attempt:

```sh
cell logs web
cell logs web --attempt ATTEMPT_UUID
cell inspect web --attempt ATTEMPT_UUID
```

Controller state now protects policy progress, manual suspension, and internal
operation source. Older daemons reject upgraded state. The worker journal and
guest protocols remain compatible with the preceding implementation. A current
CLI checks `restart_version` before transferring input to an older daemon.
Current versions are in the generated [protocol table](versions.md).

Attempt history, execution files, and internal policy operations have
[bounded retention](retention.md). A retry waits if old execution cannot be
safely collected. Operator receipts survive collection, while expired attempts
and their logs return an explicit not-retained response.

See [the design](restart-design.md) and
[verification](../verification/restart.md) for the state model and real-VM checks.
