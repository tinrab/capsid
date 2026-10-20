# Cluster placement verification

Service definitions accept `[placement] mode = "cluster"` and exact label
requirements. The controller selects online enrolled workers and creates each
instance with its immutable node assignment. Deployment, scaling, rolling
updates, rollback, and removal reuse the existing workload controller. Omitted
placement retains the local wire format and execution behavior.

See [deploy a service across workers](../docs/placement.md) for commands.

## Resource and recovery contract

The instance creation transaction reads accepted allocations before choosing a
worker. Those instances are the resource reservations, so there is no independent
allocation table to recover or synchronize. A lost creation response returns the
same instance and worker. A rebuilt controller projection restores the assignments
from accepted history.

Placement filters fresh worker sessions, architecture, Linux and Firecracker
support, execution and scheduling capabilities, exact labels, and public-egress
prerequisites. The first architecture is `x86_64`. Among fitting workers, it prefers
fewer allocations of the same workload, then lower assigned CPU count, then node
ID. Existing explicitly selected instances also consume the placement budget.

Each assignment reserves its requested vCPUs, guest RAM plus worker-reported host
overhead, and its complete private-disk limit. CPU reservations cannot exceed
reported logical CPUs. Memory reservations leave 512 MiB of host headroom, and
the next VM must also fit current available memory. Disk reservations leave
512 MiB of cleanup headroom. Disk accounting conservatively subtracts the complete
private-disk limits from reported free bytes, even when backing files already
consume space. It can block placement before the filesystem is actually full.
Artifact acquisition separately uses the worker cache quota and final local
admission; placement does not promise that a missing image fits that cache.

Stopped, disconnected, uncertain, and deleting instances retain reservations.
Only confirmed resource removal releases them. A stopped instance therefore
keeps capacity for retained start. Pending replicas have no worker assignment and
show a bounded placement diagnostic. Agent labels come from repeatable
`--label KEY=VALUE` options and must be supplied again on agent restart.

The worker repeats CPU, memory, and disk admission before launching a VMM. An
explicit `run --node` can request more CPU than the worker has, but final admission
rejects that launch before `launch.intent`. A capacity report alone never launches
a VM. The worker still needs an authenticated, durably accepted command.

Remote workload teardown waits for current-attempt termination proof and bounded
completion logs. The controller saves those logs before authorizing removal.
Rolling replacement can place the candidate on another worker and retain the old
instance until the candidate runs. Reconnection resumes pending scale-down rather
than treating an offline node as terminated.

Controller schema 27 protects placement policies in immutable revisions. Worker
schema 16 requires the CPU admission and service-completion behavior. A genuine
preceding executable refuses the newer worker journal without changing identity
or terminating its existing VM. Cluster registry schema remains 2.

## Qualified artifact

The portable archive is
`.artifacts/cluster-placement-ready/cell-linux-amd64.tar.gz`, with 38,902,038 bytes.

```text
archive SHA-256: fd878694b9e7c34f17689ed3cbff94ed795edce7b635644e91b72fe5696fc37d
CLI SHA-256:     765bc1998e6a6f465be639e521d882ac0916ea90eceee01264dafc863974d610
```

Firecracker 1.17.0 and guest inputs match the preceding remote-dispatch archive
byte for byte. The genuine predecessor has controller schema 26 and worker schema
15, with archive SHA-256
`2ac31daf4a92ace3e2a9a6141c1363ce1bbe0baf7fd129cb273ed7b8800dd39a`.

All 301 workspace tests pass with all features. Clippy passes with warnings denied.
Native checks use the exact packaged executable:

| Exercise                                             | Checks |
| ---------------------------------------------------- | -----: |
| Two-worker service placement and recovery            |     10 |
| Explicit remote execution and authenticated transfer |     13 |
| Existing local replica scaling and routing           |     10 |
| Installation format guards                           |     13 |
| Forward upgrade at all six interruption boundaries   |     30 |
| Total                                                |     76 |

The placement driver starts separate controller and worker profiles with real
mTLS and KVM. Each worker has affinity to one logical CPU to make capacity
exhaustion observable. It verifies:

- An unchanged definition runs on the sole online worker, then scales across two
  workers after the second agent connects.
- Worker admission rejects explicit CPU overcommit before VMM launch.
- A stale capacity snapshot cannot allocate a second CPU on a full worker.
- Unmatched labels remain pending and can be removed without launching execution.
- Controller SIGKILL and deployment replay preserve scale, assignments, and actual
  VMM identities.
- Offline execution remains owned. Replaying an old scale request cannot restore
  an earlier desired count.
- Worker reconnection completes scale-to-zero with termination proof, private-disk
  cleanup, and controller-retained logs.
- Rolling revision replacement uses another worker, then collects the previous
  execution and retains its logs.
- Declaration removal waits for all owned instances and private disks.

Run the feature exercise with:

```sh
uv run --offline python scripts/test_cluster_placement.py \
  --archive .artifacts/cluster-placement-ready/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-placement-report \
  --diagnostic-unjailed
```

The machine-readable audit is `.artifacts/cluster-placement-ready/report.json`.
Its rerunnable `audit.py` verifies package identity, 57 frozen source files,
acceptance reports, and cleanup. All 101 recorded final-test process identities
have ended. The working trial's 22 recorded process identities also ended, and
its temporary state was removed. That trial found a verifier lookup by a released
workload name; the corrected packaged exercise uses the retained workload ID.

## Scope still open

These tests use two worker profiles on one Linux kernel in diagnostic unjailed
mode. They establish neither physical cross-host qualification nor production
containment. Existing independent-kernel standalone tests do not qualify this
cluster path.

This archive qualified services without publications or mounts. Subsequent
work adds [remote jobs](remote-jobs.md), [attachments](remote-attachments.md),
[direct service ingress](remote-ingress.md), and
[volume-aware placement](remote-volumes.md), each with its own evidence.
Automatic instance restart policies, drain, and replacement after worker
failure remain open. Placement does not migrate existing private disks, infer
termination from a heartbeat timeout, or make arbitrary controller-history
rollback safe. Image locality preferences and reported allocation totals in node
inventory also remain future work.
