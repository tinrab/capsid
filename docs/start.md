# Restart a retained instance

Stop and start an instance to keep its files and launch configuration:

```sh
cell stop web
cell start web
cell attempts web
```

`start` keeps the instance ID, private writable disk, resource limits, published
ports, egress policy, arguments, environment, user, and working directory. It uses
the instance's pinned application image, kernel, and runtime. A changed registry
tag or daemon guest bundle does not change that selection. Starting requires no
registry access or image conversion.

Each start allocates a new application attempt. The preceding VM and supervisor
must have terminated, and network cleanup must have completed. A temporary
file-management guest blocks start until it releases the disk. A fresh start
request requires a stopped or failed instance with a retained writable disk.
For an unknown execution, stop it and confirm termination first.

If the retained disk is missing, start fails. The supervisor also checks disk
retention before preparation, so losing the disk after admission cannot silently
produce an empty filesystem. An initial admission failure proves no allocation
occurred; with no preceding allocated attempt, start can create the first disk.
Other initial failures without a retained disk require removal and a new `run`
request.

For an instance with [automatic restart](restart.md), stop persists policy
suspension and explicit start resumes the policy. Replaying an old stop operation
does not suspend a later start.

## Output and retries

Instances created with `run --rm` cannot be started again. Their persisted
cleanup policy requires a new creation request for another execution.

By default, `start` waits for confirmed application launch and prints the instance
name. Readiness remains a separate observation in `inspect`. Use `--attach` to
stream output and return the application's exit status:

```sh
cell start --attach batch
```

Ctrl-C requests a stop of that selected attempt. A concurrent later start cannot
redirect the interrupt to a different attempt. A log follower also stays on the
attempt selected when following began.

The CLI prints a start request UUID on stderr. To retry after losing a response,
repeat the original command with that UUID:

```sh
cell start web --request-id 61e2de8b-66dd-4668-af87-c2f8e27ae166 --json
```

`--json` returns the durable operation, including its instance ID, selected
attempt ID, and state. Repeating a UUID returns that original operation. It does
not start another attempt after a later stop, failure, or restart. An attached
retry reads the selected attempt's retained logs and outcome. A new execution
needs a fresh request UUID. Different concurrent requests cannot launch two
attempts on the same instance disk.

[Attempt retention](retention.md) bounds historical outcomes and logs, including
after explicit starts. An old operator request still returns its original
operation after its attempt expires. Attaching to an expired attempt reports
that it is no longer retained. A new start requires history capacity and
metadata filesystem headroom; retry and explicit stop bypass new-start admission.

Reusing an instance name after removal cannot retarget an old start request to
its replacement. Removed instance IDs retain operation tombstones. Manually
removed instances lose their files and logs. [Automatic removal](auto-remove.md)
additionally retains bounded completion output and the final observation by ID.

## Prior attempts

List attempts in execution order. The last entry is the current attempt:

```sh
cell attempts web --json
cell inspect web --attempt ATTEMPT_UUID
cell logs web --attempt ATTEMPT_UUID
cell logs web --attempt ATTEMPT_UUID --serial
```

Prior outcomes and logs remain available until instance removal. Application
output and serial output each retain their existing 64 KiB window per attempt.
Log offsets belong to the selected attempt. The API rejects an attempt belonging
to another instance or a temporary management guest.

Starting creates a new guest execution environment. Old exec commands and terminal
sessions end with their VM and cannot be resumed in a later attempt. Upload copy
receipts live on the private disk and survive application stop/start cycles.

`rm` collects the private disk and the directories of every owned attempt.
Interrupted removal resumes without launching an application.
[Named volumes](volumes.md) have a separate lifetime and survive instance removal.

## API and compatibility

The local API exposes these routes:

| Route                                                | Result                                         |
| ---------------------------------------------------- | ---------------------------------------------- |
| `POST /v1/instances/TARGET/start`                    | Operation selected by the request UUID         |
| `GET /v1/instances/TARGET/attempts`                  | Prior outcomes followed by the current attempt |
| `GET /v1/instances/TARGET/attempts/ATTEMPT_UUID`     | One owned attempt                              |
| `GET /v1/instances/TARGET/logs?attempt=ATTEMPT_UUID` | Output for that attempt                        |

Lifecycle mutation bodies contain `request_id` and an optional `expected_attempt`
precondition. This precondition applies before a new mutation is accepted. A
retry of an already accepted operation returns its original selection.

The controller schema binds lifecycle operations to attempts, retains history, and
protects volume references. The worker journal requires volume-aware
attachment, retained-disk handling, and collection of all attempts. Existing
records migrate on daemon startup. A live VM started by an
older supervisor stays on its original attempt. Older daemons reject the upgraded
state. See [restart verification](../verification/start.md) for evidence and commands.

Current controller and worker schema versions are listed in [protocol versions](versions.md).

## Claim a warm sandbox

A local pool keeps fresh filesystem-template clones running for later claims.
Create a [filesystem template](../cell-cli/src/template.rs) first, with the
dependencies and long-lived idle application you want in every sandbox.
Save a pool declaration as `pool.toml`:

```toml
name = "agents"
template = "python"
ready = 1
max_total = 2
lease_ms = 900000
max_lease_ms = 3600000
egress = "none"
argv = ["/bin/sleep", "infinity"]

[resources]
vcpus = 1
memory_mib = 512
writable_mib = 128
```

The private disk capacity must match the template. The total limit includes
starting, ready, leased, and retiring members until cleanup finishes.

```sh
cell pool create pool.toml
cell pool inspect agents
cell pool claim agents --lease-seconds 900 --wait-seconds 20 --json
cell exec INSTANCE_ID -- python task.py
cell cp INSTANCE_ID:/work/result.json ./result.json
cell pool release LEASE_ID --expected-attempt ATTEMPT_ID
cell pool pause agents
cell pool resume agents
cell pool rm agents
```

Claim output includes the lease, instance, attempt, and accepted deadline.
Without `--json`, claim prints the instance ID. Use `--request-id` to retry a
claim after a lost response, or retrieve it with `cell pool lease REQUEST_ID`.
Waiting is bounded to 20 seconds. `cell pool cancel REQUEST_ID` cancels an
uncommitted claim. Cancellation does not release an active lease.

Release destroys the used sandbox. Replenishment creates a fresh writable disk
from the pool's pinned template. The supervisor enforces lease expiry during
controller outages. Controller restart preserves committed leases and cancels
uncommitted claims. There is no lease renewal or automatic attempt replacement.
An unknown execution outcome fences the lease and retains its attempt for
confirmed termination and cleanup.

Pause blocks claims and replenishment while existing leases continue. Removal
waits for those leases to end. `cell pool rm agents --force` terminates them.
Use `cell pool resize agents --ready 1 --max-total 2` to change capacity.
The template and application configuration require a new pool to change.

Pools support local filesystem templates and existing egress settings. Published
ports, private networking, managed secrets, external storage, and memory-snapshot
restoration are outside this pool contract. Access uses the existing
administrative socket permissions. A lease is not a separate tenant credential.
