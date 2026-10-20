# Run an enrolled worker agent

The worker agent runs assigned applications under controller authority.
It reports capacity, renews its certificate, and downloads verified prepared
images over its authenticated controller connection. Its VMs use independent
supervisors and survive agent restart.

After [enrolling empty worker state](cluster.md), start the agent as the account
that owns that state:

```sh
cell worker --state-dir /var/lib/cell-worker --diagnostic-unjailed
```

The diagnostic flag selects the existing development mode. Startup checks usable
KVM by creating and releasing an empty VM. It also acquires the state's daemon
lock, so another agent cannot own the same directory.

From the controller, inspect registered nodes:

```sh
cell cluster nodes
cell cluster nodes --json
cell --context vps cluster nodes --json
```

Set `NODE_ID` to the enrolled worker's ID from that inventory. Submit a detached
application through the selected controller:

```sh
cell run -d --node "$NODE_ID" --name app demo
cell inspect app
cell stop app
cell start app
cell stop app
cell rm app
```

Use a controller image name or registry reference for `demo`. The controller
prepares the image; the worker downloads only its assigned immutable artifacts
and verifies their digests. The same `--node` option accepts `--prepared` input.
Reuse `--request-id UUID` after a lost response to recover the original instance.

Remote runs currently require `-d`. Use a
[cluster service declaration](ingress.md) for published ports. Mounts require
[volumes owned by the selected worker](volumes.md#enrolled-workers).
Automatic instance restart policies remain separate work.
`--rm` retains bounded completion logs on the controller before removing worker
resources. Ordinary stop and start retain the private disk on its original node.
Explicit selection does not provide automatic placement or cluster reservations.
The controller admits at most 128 retained active instances per worker.

For automatic placement of services and finite jobs, use a workload with
`[placement] mode = "cluster"`. Advertise labels with repeatable
`cell worker --label KEY=VALUE` options. See [service placement](placement.md).

The list distinguishes `never_connected`, `online`, `offline`, and `revoked`.
Online means a fresh authenticated report belongs to the current controller and
worker incarnations. It does not grant a resource reservation or prove that a VM
has started. Offline reports remain historical; losing an agent cannot prove
that workload execution stopped or local storage became available elsewhere.

To inspect the agent on its own machine:

```sh
cell node status --state-dir /var/lib/cell-worker
```

The JSON includes saved connectivity, certificate expiry, renewal and execution errors,
and `process_live`. That last field checks the actual PID and start ticks on the
recorded kernel. Saved `connected` state from a killed process remains historical
when `process_live` is false. Both `worker` and `node status` operate on the
invoking machine and reject explicit `--context` or `--socket` selection.

Leave the agent running through controller interruptions. It reconnects without
changing node identity. The worker saves an increasing process generation before
connecting; the controller allocates a durable generation for each listener
incarnation. Ordered reports reject superseded sessions, gaps, and conflicting
retries. An identical report retry gets its original acknowledgement without
refreshing liveness. New observations normally arrive every two seconds; ten
seconds without a fresh accepted report makes the node offline.

The agent renews its certificate and rotates its key with one hour remaining.
It also resumes an existing pending renewal before that window. Transient
renewal failures remain visible while the previous credential is valid.
Expired credentials and revocation stop authenticated agent activity and leave
an actionable status. Use the explicit
[credential recovery workflow](cluster.md#recover-expired-worker-credentials)
to retain the same node and execution history. The agent does not mint another
node or enroll with a replacement identity.
Stop the agent before using the separate manual `node renew` command.

Use Ctrl+C or SIGTERM for a normal stop. The agent closes its session when the
controller is reachable, then saves `stopped` status and releases its lock.
Accepted VM execution continues in its independent supervisors.
SIGKILL leaves the prior status intact, so use `process_live` and controller
heartbeat expiry to distinguish saved observations from current liveness.

Image acquisition runs separately from control polling. A missing or blocked
download leaves the accepted launch pending while stop and removal commands
continue. Workers default to an 8 GiB artifact-cache budget. Execution-channel
errors also appear in the node's last controller report from `cluster nodes --json`.

The protocol and fault evidence are in
[worker session verification](../verification/worker-sessions.md) and
[remote dispatch verification](../verification/remote-dispatch.md).
[Service placement](placement.md) reserves CPU, memory, and private-disk capacity.
Agents advertising `scheduling.history_version = 1` also perform automatic
[remote history collection](../verification/remote-history.md).
Agents advertising `attachment_version = 1` support live logs and ordinary or
interactive exec through [outbound attachment channels](exec.md#remote-workers).
Agents advertising `remote_copy_version = 1` also support
[file copy for running instances](copy.md#enrolled-workers). Agents advertising
`management_version = 1` also support stopped copy through worker-local helpers.
Workers started with `--ingress-endpoint PRIVATE_IP:PORT` also advertise direct
[service ingress](ingress.md). Agents advertising `remote_volume_version = 1`
support [worker-owned volumes](volumes.md#enrolled-workers). Use
[node drain](drain.md) for explicit evacuation. Eligible stateless services can
also [regain capacity after worker loss](failure.md), while old execution
ownership, local data, and uncertain job outcomes remain retained.
