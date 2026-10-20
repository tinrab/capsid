# Local orchestration acceptance

This record covers milestone 3 on one Linux KVM host. Installation on separate
machines belongs to the remote standalone milestone. The open image-release
tasks in `todo.md` also remain separate. Jailed-system qualification remains
deferred at the user's request.

## Requirements and checks

| Milestone requirement                                                                  | Evidence                                                                                                                                                    |
| -------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Declarative services, immutable revisions, equivalent reapply, and recoverable removal | `test_workloads.py --faults`, including controller loss at acceptance, creation, deletion, and resource removal                                             |
| Explicit restart policies and durable manual stop                                      | `test_restart_policies.py --faults`, including scheduling, admission, committed starts, uncertainty, and removal                                            |
| Bounded attempt history and output                                                     | `test_attempt_retention.py --faults`, including interrupted collection and preserved disk contents                                                          |
| Finite jobs, retained results, bounded retry, and explicit unknown-outcome handling    | `test_jobs.py --faults`, including live execution through controller loss and interrupted retry waits                                                       |
| HTTP and file readiness independent of process creation                                | `test_readiness.py`, including withdrawal, preserved streams, guest management, and controller loss                                                         |
| Healthy service capacity survives failed updates                                       | `test_updates.py --faults` and the completed [scaling acceptance](scaling-qualification.md)                                                                 |
| Explicit rollback survives controller loss without duplicate candidates                | `test_rollback_faults.py`, including all five candidate transition checkpoints, an unread response, original receipt replay, and a persisted drain deadline |
| Exclusive volume ownership during stateful replacement                                 | Update, rollback, and scaling tests check actual previous VMM termination and the original volume identity and data                                         |
| Desired replica reconciliation and manual scaling                                      | [Scaling acceptance](scaling-qualification.md), including 0..16 replicas, rollout interactions, capacity, zero/up, and remote control                       |

The rollback driver exercises the rollback command separately from deployment.
It moves the registry tag and prunes before selecting historical revisions.
Recovery must preserve the candidate launch, VM attempt if already allocated,
cleanup request IDs, and pinned image without another registry acquisition.
Each completed replacement has one recorded creation and one application start.

The driver also removes an accepted rollback before candidate creation, restarts
the controller, and deploys another service with the same name. Replaying the
old rollback must return the removed owner without creating its cancelled
candidate or changing the replacement service.

## Recorded evidence

Six current-build reports passed on this host:

| Report directory under `/tmp`           | Checks | Driver                               |
| --------------------------------------- | -----: | ------------------------------------ |
| `cell-orchestration-jobs-faults`        |     15 | `test_jobs.py --faults`              |
| `cell-orchestration-restart-faults`     |     23 | `test_restart_policies.py --faults`  |
| `cell-orchestration-workloads-faults`   |     16 | `test_workloads.py --faults`         |
| `cell-orchestration-readiness`          |      9 | `test_readiness.py`                  |
| `cell-orchestration-retention-faults`   |      9 | `test_attempt_retention.py --faults` |
| `cell-orchestration-rollback-qualified` |      9 | `test_rollback_faults.py --faults`   |

These reports contain 81 completed checks and 154 unique recorded process
identities, all ended. Every report has a null retained state root and no
cleanup error. The retained-attempt test creates 24 actual attempts and verifies
bounded history, logs, worker records, and disk ownership receipts.

The normal executable is
`/tmp/cell-scaling-schema20-qualified-normal`, SHA-256
`4794cef37fcb4d3b06157a89f0c3cfddc62464a17fe9d8565f8014a2eaddb1a6`.
The fault executable is
`/tmp/cell-scaling-schema20-qualified-fault`, SHA-256
`84cdf6e508b86d8b6e4394dc7784a2e33e92829c879ec587ada96d8be3f7f994`.
At qualification, the normal executable was rebuilt from the source and matched
`target/debug/cell`. This delivery changed Python verification and
documentation only. The source's existing 196 Rust tests and warning-denied
Clippy results remain recorded in [scaling acceptance](scaling-qualification.md).

The combined audit includes those six reports and the nine current-build
scaling, update, integrity, upgrade, and SSH reports. It covers 176 completed
checks and 378 unique ended process identities. It excludes older-build
regressions and failed driver runs. Recheck the retained reports with:

```sh
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-orchestration-local-manifest.json \
	--output /tmp/cell-orchestration-local-audit.json
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-orchestration-current-manifest.json \
	--output /tmp/cell-orchestration-current-audit.json
```

Two failed rollback-driver runs remain at
`/tmp/cell-orchestration-rollback-faults` and
`/tmp/cell-orchestration-rollback-recovery`. The first submitted by workload UUID
but retried by name, changing the request's target. The second expected a string
instead of the API's tagged removal state. Their archived drivers match their
recorded hashes. Both runs cleaned up every recorded process and are excluded
from passing counts. The corrected full driver passed all nine checks.

## Reproduce

Use the host Rust toolchain inside `nix develop`. Build and preserve a fault
executable, then restore the normal executable before testing ordinary behavior:

```sh
cell_binaries=$(mktemp -d /tmp/cell-orchestration-binaries.XXXXXX)
CARGO_INCREMENTAL=0 cargo build -p cell-cli --features fault-injection --locked -j2
cp target/debug/cell "$cell_binaries/cell-fault"
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j2
cp target/debug/cell "$cell_binaries/cell"
```

Set `cell_assets` and `cell_prepared` to independently built, checksum-pinned
builder and prepared fixture manifests. Use fresh report directories:

```sh
cell_assets=/path/to/builder/builder.json
cell_prepared=/path/to/fixture/prepared.json
cell_reports=$(mktemp -d /tmp/cell-orchestration-reports.XXXXXX)

for suite in jobs workloads rollback_faults; do
	uv run --no-project "scripts/test_$suite.py" \
		--cell "$cell_binaries/cell-fault" --assets "$cell_assets" \
		--faults --diagnostic-unjailed --report-dir "$cell_reports/$suite"
done

uv run --no-project scripts/test_restart_policies.py \
	--cell "$cell_binaries/cell-fault" --assets "$cell_assets" \
	--prepared "$cell_prepared" --faults --diagnostic-unjailed \
	--report-dir "$cell_reports/restarts"

uv run --no-project scripts/test_attempt_retention.py \
	--cell "$cell_binaries/cell-fault" --prepared "$cell_prepared" \
	--faults --diagnostic-unjailed --report-dir "$cell_reports/retention"

uv run --no-project scripts/test_readiness.py \
	--cell "$cell_binaries/cell" --assets "$cell_assets" \
	--prepared "$cell_prepared" --diagnostic-unjailed \
	--report-dir "$cell_reports/readiness"
```

Update and scaling reproduction commands are recorded in
[scaling acceptance](scaling-qualification.md). The retention fault driver
accelerates backoff through an explicit test flag. The restart delivery's
[stable-running check](restart.md) separately measured the normal 60-second
reset interval.

Use `scripts/audit_scaling_reports.py` to audit these reports as well as scaling
reports. Its manifest has `schema_version: 1` and a `reports` array. Each entry
specifies `directory`, `driver`, `binary`, and the expected `checks` count.
Readiness and retention entries also specify `process_field: "processes"`.
Other drivers use the default `observed_processes` field. The rollback entry
specifies `auxiliary_drivers.program_driver_sha256` for `scripts/test_updates.py`.
The auditor checks report status, retained state, executable and driver hashes,
distinct completed checks, and actual recorded process death.

## Evidence limits

These checks kill and restart owned controllers and use actual Firecracker
process identities to check execution and cleanup. Prior-boot cases alter owned
test records after process termination. They do not simulate a physical host
reboot or power failure. Storage-pressure, network isolation, older-controller
upgrade, and separate-machine installation have their own acceptance records.
