# Service updates and rollback

`cell deploy` accepts a changed definition for an existing service. It creates
an immutable revision and replaces replicas with at most one candidate at a time
across the service. Each serving instance remains selected until its candidate
is ready. Rollback selects an explicit historical revision for replacement while
retaining the current desired count.

A revision becomes eligible for rollback when its image acquisition completes.
Its original VM need not have been created. Cancelling that launch preserves the
revision's pinned manifest and resolved process configuration. Rollback uses a
fresh launch identity and does not resolve the image alias again.

Service declarations accept 0..16 replicas. Count-only changes preserve the
template generation and do not retry a failed replacement. Multi-replica updates,
failed candidates, rollback, and count changes have
[real-VM acceptance coverage](../verification/scaling-qualification.md).
Finite jobs retain separate completion and retry semantics.

Inspection separates desired configuration from serving execution.
`workload.revision` selects the desired template; `workload.replicas[].revision`
selects each replica's serving template. Rollout state belongs to the replica.
A failed candidate leaves the previous serving selection and the failed desired
revision visible. See [workload inspection](workloads.md) for the JSON fields.

## Update a service

Use the existing service file and add readiness and replacement settings:

```toml
name = "web"
kind = "service"
image = "nginx:alpine"
publish = ["8080:80"]
egress = "none"

[readiness]
kind = "http"
port = 80
path = "/"

[update]
strategy = "rolling"
ready_timeout_ms = 60000
drain_timeout_ms = 5000
```

Deploy the file, change its image reference or another launch setting, and
deploy it again:

```sh
cell deploy ./web.toml
cell workload inspect web
cell workload revisions web
```

The default strategy is `rolling`. It allows one extra application instance.
Without enough replacement capacity, the rollout reports `update-blocked` in
`workload ls`; inspection includes the reason. It waits without stopping the
serving instance or repeatedly allocating failed VM attempts. Builder VMs use
their existing separate admission limits.

Once a candidate exists, the controller waits up to `ready_timeout_ms` for
observed startup and readiness. The default is 60,000 milliseconds, with an
allowed range of 100 through 600,000. Capacity waits and image acquisition do
not consume this startup deadline. A deadline that crosses a host reboot fails
conservatively. Controller restart within the same boot preserves the deadline.

Use a readiness check that represents the application's ability to serve.
Without one, successful process launch is sufficient to select the candidate.
Failed startup or readiness cancels the candidate and removes its owned
resources while retaining the previous serving selection. A failed rollout
does not reapply itself automatically.

The synchronous command waits for rollout cleanup. `--detach` returns the
accepted selection immediately. A client timeout or disconnect does not cancel
the rollout. Use `--request-id UUID` for retries of a particular mutation.

## Traffic and cleanup

The controller persists the new serving selection before changing the service
publisher's route. It waits for the publisher to acknowledge the candidate's
actual attempt. Existing connections keep their original target, and new
connections use the candidate. Connection accounting includes handshakes
captured before the route change.

After acknowledgement, old connections may drain for `drain_timeout_ms`.
The default is 5,000 milliseconds; the allowed range is 0 through 300,000.
The controller then stops and removes the old instance. At the deadline,
remaining old connections can be interrupted. It does not rebind the service's
host ports during replacement.

If the promoted candidate loses readiness before retirement begins, the
controller restores the previous selection and cancels the candidate. After
retirement begins, the candidate is committed; its ordinary readiness and
restart policies govern subsequent failures.

Controller restart resumes each transition with the same identities. Removal
of a declaration stops both serving and candidate instances and cancels pending
acquisition in the removal transaction. Name and volume release wait for their
cleanup and publisher termination.

Manual stop of the serving instance before promotion cancels the rollout and
keeps the service stopped across controller restart. Manual stop after promotion
keeps the selected replacement stopped and finishes retiring the previous
instance. Updating an already manually stopped service fails; explicitly start
it before requesting an update. Retired instances cannot be started separately.

## Roll back

List revisions and select the UUID to deploy:

```sh
cell workload revisions web
cell workload rollback web REVISION_UUID
```

Rollback uses the prior launch's resolved image, process configuration, and
pinned volume UUIDs. It creates a fresh instance and private writable disk.
It does not refresh a registry tag or reuse a removed instance's creation
request. An initial revision whose image acquisition never completed has no
pinned image and cannot be rolled back to.

Revisions protect their prepared images and pinned volumes while the declaration
exists, including after their instances are removed. `image prune --all` keeps
these images. Declaration removal releases the pins. Revision metadata and
mutation receipts remain inspectable after removal; a removed declaration
cannot start a rollback.

Reapplying equivalent input shares its existing selection. Moving a mutable
image tag does not change that selection. An old deployment or rollback request
still reports its accepted revision, count, and generations after later updates
or name reuse. Replaying the receipt never reapplies the old definition. JSON responses
include `submission` separately from the current desired and serving revisions.

Only one candidate rollout may be active across the service. A different template
or explicit rollback conflicts while that candidate is in progress. Equivalent
submissions share its selection. Count changes can proceed during a rollout and
use the same withdrawal and removal rules as ordinary scaling.

## Exclusive local volumes

Changing a service that uses any named local block volume requires:

```toml
[update]
strategy = "stop-before-start"
```

The controller stops the previous instance and confirms actual execution
termination before creating the replacement. It also waits for stopped-instance
file-management work to release storage. Publication pauses during replacement;
the declared host ports remain reserved.

A failed stateful update leaves the previous instance stopped. An explicit
rollback uses stop-before-start automatically when either revision uses local
volumes. It preserves committed volume contents. Rollback replaces application
code and configuration; it does not undo database migrations or restore data.

## Inspection and diagnostics

`workload inspect` shows the serving `instance`, optional `candidate`, and
`workload.replicas[].rollout`. Each rollout has separate progress and immutable selections:

| Phase       | Meaning                                                                      |
| ----------- | ---------------------------------------------------------------------------- |
| `preparing` | Acquiring an image or waiting for capacity, storage, or publisher capability |
| `starting`  | Waiting for observed candidate startup and readiness                         |
| `switching` | Serving selection committed; publisher acknowledgement pending               |
| `draining`  | New traffic switched; old connections may continue                           |
| `retiring`  | Previous instance stop and removal in progress                               |
| `aborting`  | Candidate cancellation and cleanup in progress                               |
| `succeeded` | Replacement selected and previous instance removed                           |
| `failed`    | Candidate removed; original failure diagnostic retained                      |

Application and serial tails are captured before service instance removal.
Use `cell logs INSTANCE_UUID` or `cell logs --serial INSTANCE_UUID` after cleanup.
These tails share the node's latest 128 completion records with `--rm`, bounded
to 16 MiB of raw output. Older tails expire while completion offsets and outcomes
remain. Private files are removed with the instance.

Host binding addresses and ports cannot change during an update. Remove and
redeploy to change them. Guest destination ports can change while retaining the
same host bindings.

Older VM-owned publications require recreation before updates. An existing
independent publisher without route-fencing capability also blocks replacement
before candidate creation while keeping the old service available. Recreating
the declaration starts a compatible publisher. Recovery after publisher loss
also starts the upgraded executable. An upgrade does not retrofit handshake
accounting into an already running process.

Controller schema 15 protects launch and rollout ownership from older daemons.
Guest protocols and trusted guest binaries are unchanged. See the
[protocol table](versions.md) for current capabilities.
Recorded results and reproduction commands are in
[update verification](../verification/updates.md).
