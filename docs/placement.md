# Deploy workloads across workers

Enroll workers with [your controller](cluster.md). Start each agent with any labels
that its workloads require:

```sh
cell worker --state-dir /var/lib/cell-worker --diagnostic-unjailed --label pool=compute
```

Labels belong to the agent's configuration. Supply them again when restarting the
agent. Check their accepted values in `cell cluster nodes --json`.

Save a service as `agents.toml`:

```toml
name = "agents"
kind = "service"
image = "alpine:3.22"
replicas = 1
egress = "none"
entrypoint = "/bin/sh"
command = ["-c", "while :; do sleep 1; done"]

[resources]
cpu = 1
memory = "128MiB"
writable = "32MiB"

[placement]
mode = "cluster"

[placement.labels]
pool = "compute"
```

Deploy through the controller, then change its desired count:

```sh
cell deploy ./agents.toml
cell scale agents --replicas 2
cell workload inspect agents
cell scale agents --replicas 0
cell workload rm agents
```

If you initially have one matching worker, use the same file after adding another.
The controller prepares each revision once and transfers its immutable image to
the selected workers. Inspection shows each instance's `worker` ID. A pending
replica's `blocked` field explains that no matching worker has available capacity.
Use `-d` to return after declaration acceptance while placement remains pending.

Reapply a changed definition to perform a rolling revision update. The controller
waits for a candidate to run before removing the previous instance. A full cluster
leaves the candidate pending until capacity is available. `--request-id UUID`
preserves deployment and scaling receipts across lost responses. Replaying an old
receipt does not restore an older desired count.

Omit `[placement]` to use existing local execution. Cluster placement supports
services and [finite jobs](jobs.md). Mounts pin execution to the
[volume's owning worker](volumes.md#enrolled-workers). Automatic instance restart
policies remain unsupported for cluster placement. Published services require a worker with
[direct service ingress](ingress.md). Live logs, exec, and copy use their existing
worker channels. [Node draining](drain.md) disables placement and moves eligible
services through normal rollout. A disconnected worker keeps ownership of its
execution and private disks. After the failure grace period, eligible
[stateless service capacity](failure.md) can be replaced elsewhere while old
removal remains pending. Volume-backed workloads and jobs remain on their node.

See [placement verification](../verification/cluster-placement.md) for resource
accounting, recovery behavior, and the tested limits.
