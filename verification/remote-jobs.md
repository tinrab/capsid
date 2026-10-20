# Remote finite job verification

Finite jobs accept `[placement] mode = "cluster"`. The existing job controller
keeps bounded retry budgets, operation receipts, deadlines, and explicit
acknowledgement of uncertain outcomes. Retained retries use the original worker
and private disk. They do not select another host after a heartbeat failure.

See [finite jobs](../docs/jobs.md) for definitions and commands.

## Ownership and completion

Initial placement requires an online matching worker advertising
`scheduling.jobs_version = 1`. An older execution-capable agent leaves the
declaration pending. The client checks `remote_job_version = 1` before submitting
a cluster job. Upgrade the controller before upgrading agents.

A remote result or retry requires current-attempt termination proof and a
completion receipt. The worker records completion for every remote allocation,
including jobs without service publisher ownership. Stop and timeout requests
remain durable while a worker is disconnected. A timeout cannot become a finished
result while its actual VM remains live. Controller outage can delay enforcement.

An unknown job never selects automatic retry, even with `retry = "on-failure"`.
Explicit `--allow-unknown` creates a new run while preserving the prior unknown
result. Its stop/start plan fences surviving execution before reusing the disk.
Lost response retries select the same run, attempt, and node.

Controller schema 28 stores application and serial tails by instance and attempt.
Each tail is at most 64 KiB. The table retains 128 remote attempt completions.
Observation receipts keep the incoming digest and log offsets without duplicating
the log buffers. Exact message replay still compares the original digest.
Eviction of a tail does not erase its termination receipt or block an authorized
retry. Legacy completion records retain their existing separate retention policy.

Historical output survives another attempt, workload removal, and controller
projection reconstruction while its tail remains retained. Log reads use both
instance and attempt identities. They can read a retained completion after
resource cleanup has removed execution history. A request for another instance's
attempt cannot read that tail. An unavailable remote tail returns an explicit
error; live attachment routing remains pending.

Worker schema 17 requires the completion-transfer behavior. A genuine preceding
worker refuses the newer journal before changing node identity or touching a
surviving VM. The cluster registry remains at schema 2.

Local regression checks additionally exercise removal after retained retries.
Cleanup reads the complete execution graph, independently of the CLI's bounded
completion view. A unit regression verifies that every predecessor's files are
removed and its journal records durable cleanup before the next startup ownership
check. The earlier failure and cleanup evidence are retained in
`.artifacts/remote-jobs-ready/local-regression.json`.

## Native exercise

`scripts/test_remote_jobs.py` uses actual enrolled agents, authenticated prepared
image transfer, and Firecracker VMs. Separate controller and worker profiles run
on one Linux kernel. A second available worker provides a control for the rule
that uncertain jobs are not reassigned.

Its eleven checks cover:

- A preceding agent without finite-job support leaves a declaration pending
  without creating an instance or launching a VM.
- Upgrading that agent resumes the same accepted declaration.
- Controller loss and deployment replay preserve the job and actual VMM identity.
- Agent loss preserves execution, and the genuine preceding executable refuses
  the new journal before touching that VM.
- Losing a supervisor leaves an unknown run and a surviving VMM. No automatic
  retry or reassignment occurs.
- Acknowledged retry survives a discarded HTTP response body, terminates that
  VMM, retains its disk, and preserves the unknown result and distinct output.
- Known failures retry to success within their budget. Reapply preserves the
  final attempt, and each attempt has its own log tail.
- A deadline on a disconnected worker leaves the job unfinished and its VM live.
- Reconnection completes the timeout after actual termination and log transfer.
- Manual stop during retry backoff cancels further attempts.
- Rebuilding the controller projection from accepted history preserves run
  results and output without creating worker-side controller databases.

The test flushes its counter with `/bin/busybox sync` before deliberately losing
a supervisor. Its timeout window leaves enough startup time to disconnect a
running worker before checking deadline enforcement. Working trials found the
missing fixture command, a historical log lookup after removal, and an observation
window shorter than VM startup. Trial cleanup records remain with the reports.

## Qualified package

The archive is `.artifacts/remote-jobs-ready/cell-linux-amd64-qualified.tar.gz`, with
38,916,250 bytes. It uses controller schema 28 and worker schema 17.

```text
archive SHA-256: b07353a80e2759ae91d2d0cf91182198e8a14748ae09bb144b57196642440df7
CLI SHA-256:     3e46e4c039ed31c0d7c8e0ea0fb6666e20d9a485109bef1a9660a6fc120cf567
```

The genuine predecessor is the cluster-placement archive, with controller schema
27, worker schema 16, and archive SHA-256
`fd878694b9e7c34f17689ed3cbff94ed795edce7b635644e91b72fe5696fc37d`.
Firecracker 1.17.0 and guest inputs remain byte-identical to that predecessor.

All 304 workspace tests pass with all features, and Clippy passes with warnings
denied. The exact portable executable passes 90 native checks:

| Exercise                                             | Checks |
| ---------------------------------------------------- | -----: |
| Remote finite jobs and recovery                      |     11 |
| Two-worker service placement and scaling             |     10 |
| Explicit remote execution and artifact authorization |     13 |
| Existing local finite jobs                           |     13 |
| Installation format guards                           |     13 |
| Forward upgrade at all six interruption boundaries   |     30 |
| Total                                                |     90 |

Checkpoint tests use a separate executable built from the same sources with
`--features fault-injection`. The normal development CLI is restored after making
that test copy. `scripts/test_jobs.py --faults` requires the test build; the
production archive disables those checkpoints.

All 15 checks on that separate test build pass, including durable capacity waits
and missing-disk recovery. The machine-readable audit is
`.artifacts/remote-jobs-ready/report.json`; its `audit.py` verifies the archive,
64 frozen source files, every qualification result, and process cleanup.
All 167 recorded qualification process identities have ended. The audit also
checks the 132 recorded trial identities and 116 earlier candidate identities.

Run the feature exercise with:

```sh
uv run --offline python scripts/test_remote_jobs.py \
  --archive .artifacts/remote-jobs-ready/cell-linux-amd64-qualified.tar.gz \
  --older .artifacts/cluster-placement-ready/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-remote-job-report \
  --diagnostic-unjailed
```

## Scope still open

The VM exercises use one Linux kernel in diagnostic unjailed mode. They do not
qualify physical cross-host execution or production containment.

The schema 28/17 package qualified here predates
[remote history collection](remote-history.md). That later increment enables
continued starts beyond the retained predecessor limit. Remote live logs, exec,
copy, management VMs, and volumes require
further work. Resource reservations remain conservative through retained stop
until removal, as described in [placement verification](cluster-placement.md).
Neither timeout handling nor explicit retry provides exactly-once external effects.
